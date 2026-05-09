# ============================================================
# QUESTION 8 — Traduction des résumés en français et en arabe
# ============================================================
#
# Ce script implémente la traduction automatique des résumés
# (deux pages et paragraphe) en français et en arabe, en utilisant
# Ollama localement (pas d'API externe).
#
# Outils utilisés :
# - Ollama (gemma3:4b) pour la traduction
# - pathlib pour la gestion des chemins
#
# Flux :
#   résumé (EN) → [translate_text] → résumé (FR) + résumé (AR)
#   résumés traduits → [save_translation] → fichiers .txt
#
# Note sur l'arabe :
#   La qualité de la traduction en arabe dépend du modèle Ollama.
#   gemma3:4b supporte l'arabe de façon partielle. Si les résultats
#   sont insuffisants, il est recommandé d'utiliser aya:8b ou
#   aya-expanse:8b (modèles multilingues Cohere).
# ============================================================

from pathlib import Path
import ollama


# ============================================================
# Définition des chemins du projet
# ============================================================

# Sources à traduire : résumés deux pages et résumé paragraphe
TWO_PAGE_SUMMARY_DIR = Path("book_pipeline/data/summaries/two_pages")
PARAGRAPH_SUMMARY_DIR = Path("book_pipeline/data/summaries/paragraph")

# Dossiers de sortie pour les traductions
TRANSLATION_DIR = Path("book_pipeline/data/translations")
TRANSLATION_FR_DIR = TRANSLATION_DIR / "fr"
TRANSLATION_AR_DIR = TRANSLATION_DIR / "ar"

# Modèle local utilisé avec Ollama
MODEL_NAME = "gemma3:4b"

# Langues cibles
LANGUAGES = {
    "fr": "français",
    "ar": "arabe",
}


# ============================================================
# Fonction 1 : Traduire un texte dans une langue cible
# ============================================================

def translate_text(text: str, target_language: str, language_code: str) -> str:
    """
    Traduit un texte dans la langue cible en utilisant Ollama.

    Paramètres :
    - text : le texte à traduire (en anglais ou dans une autre langue)
    - target_language : nom complet de la langue (ex: "français", "arabe")
    - language_code : code ISO de la langue (ex: "fr", "ar")

    Retourne le texte traduit sous forme de chaîne de caractères.

    Pour l'arabe, on précise en plus que l'écriture doit être
    de droite à gauche (RTL) et utiliser l'alphabet arabe standard.
    """

    rtl_note = ""
    if language_code == "ar":
        rtl_note = (
            "\nIMPORTANT : La réponse doit être entièrement en alphabet arabe "
            "(écriture de droite à gauche). N'utilise pas de translittération latine."
        )

    prompt = f"""Tu es un traducteur professionnel expert.
Traduis le texte suivant en {target_language}.
Garde le sens exact, le style et la structure du texte original.
Ne rajoute aucun commentaire, ne donne que la traduction.{rtl_note}

TEXTE À TRADUIRE :
{text}

TRADUCTION EN {target_language.upper()} :"""

    response = ollama.chat(
        model=MODEL_NAME,
        messages=[{"role": "user", "content": prompt}],
    )

    return response["message"]["content"].strip()


# ============================================================
# Fonction 2 : Traduire tous les résumés d'un dossier
# ============================================================

def translate_summaries_in_dir(source_dir: Path, summary_type: str) -> dict:
    """
    Parcourt tous les fichiers .txt d'un dossier source,
    les traduit en français et en arabe, et retourne les résultats.

    Paramètres :
    - source_dir : dossier contenant les résumés à traduire
    - summary_type : label pour les logs ("two_pages" ou "paragraph")

    Retourne un dictionnaire :
    {
        "nom_fichier": {
            "original": "texte original",
            "fr": "traduction française",
            "ar": "traduction arabe",
        },
        ...
    }
    """

    results = {}

    if not source_dir.exists():
        print(f"  ATTENTION : dossier {source_dir} introuvable, ignoré.")
        return results

    txt_files = list(source_dir.glob("*.txt"))
    if not txt_files:
        print(f"  ATTENTION : aucun .txt trouvé dans {source_dir}.")
        return results

    for file_path in txt_files:
        print(f"  Traduction de [{summary_type}] : {file_path.name}")
        original_text = file_path.read_text(encoding="utf-8")

        translations = {"original": original_text}

        for lang_code, lang_name in LANGUAGES.items():
            print(f"    → traduction en {lang_name}...")
            translated = translate_text(original_text, lang_name, lang_code)
            translations[lang_code] = translated
            print(f"    ✓ {lang_name} : {len(translated)} caractères.")

        results[file_path.name] = translations

    return results


# ============================================================
# Fonction 3 : Sauvegarder les traductions dans des fichiers
# ============================================================

def save_translations(results: dict, summary_type: str):
    """
    Sauvegarde les traductions dans les dossiers de sortie.

    Structure créée :
        book_pipeline/data/translations/
            fr/
                <nom_livre>_<summary_type>_fr.txt
            ar/
                <nom_livre>_<summary_type>_ar.txt

    Chaque fichier contient :
    - Un en-tête indiquant la langue et le type de résumé
    - Le texte traduit
    - Le texte original en dessous (pour référence)
    """

    TRANSLATION_FR_DIR.mkdir(parents=True, exist_ok=True)
    TRANSLATION_AR_DIR.mkdir(parents=True, exist_ok=True)

    for filename, translations in results.items():
        stem = Path(filename).stem
        original_text = translations.get("original", "")

        for lang_code, lang_name in LANGUAGES.items():
            translated_text = translations.get(lang_code, "")
            if not translated_text:
                continue

            lang_dir = TRANSLATION_FR_DIR if lang_code == "fr" else TRANSLATION_AR_DIR
            output_filename = f"{stem}_{lang_code}.txt"
            output_path = lang_dir / output_filename

            content_lines = [
                "=" * 60,
                f"TRADUCTION EN {lang_name.upper()}",
                f"Source : {filename}",
                f"Type : {summary_type}",
                "=" * 60,
                "",
                translated_text,
                "",
                "=" * 60,
                "TEXTE ORIGINAL (référence)",
                "=" * 60,
                "",
                original_text,
            ]

            output_path.write_text("\n".join(content_lines), encoding="utf-8")
            print(f"    Sauvegardé → {output_path}")


# ============================================================
# Fonction principale : traduire tous les types de résumés
# ============================================================

def run_all_translations() -> dict:
    """
    Lance la traduction de tous les résumés disponibles :
    - Résumés deux pages (sortie de DAG 4)
    - Résumés paragraphe (sortie de DAG 5)

    Retourne un dictionnaire avec les résultats groupés par type.
    """

    all_results = {}

    print("=== Traduction des résumés deux pages ===")
    two_page_results = translate_summaries_in_dir(TWO_PAGE_SUMMARY_DIR, "two_pages")
    all_results["two_pages"] = two_page_results

    print("\n=== Traduction des résumés paragraphe ===")
    paragraph_results = translate_summaries_in_dir(PARAGRAPH_SUMMARY_DIR, "paragraph")
    all_results["paragraph"] = paragraph_results

    return all_results


# ============================================================
# Point d'entrée pour test direct (hors Airflow)
# ============================================================

if __name__ == "__main__":
    print("=== Test de translate.py ===")
    all_results = run_all_translations()

    for summary_type, results in all_results.items():
        if results:
            save_translations(results, summary_type)

    print("\nTraduction terminée.")
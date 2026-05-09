# ============================================================
# DAG 8 — Traduction des résumés en français et en arabe
# ============================================================
#
# Ce DAG correspond à la Question 8 du projet.
# Il traduit les résumés (deux pages + paragraphe) en français
# et en arabe en utilisant Ollama localement.
#
# Prérequis :
#   - dag_summarize_two_pages (DAG 4) doit avoir été exécuté
#   - dag_summarize_paragraph (DAG 5) doit avoir été exécuté
#   - Ollama doit être actif avec le modèle gemma3:4b
#
# Flux des tasks :
#
#   verify_summary_dirs
#         ↓
#   load_summaries
#         ↓
#   translate_to_french  ──┐
#                          ├──→ save_all_translations
#   translate_to_arabic  ──┘
#
# Note : Les traductions FR et AR sont lancées en parallèle
# (elles ne dépendent pas l'une de l'autre).
# ============================================================

from airflow.sdk import dag, task
from datetime import datetime
import sys
from pathlib import Path

# Ajouter le dossier scripts/ au path Python
sys.path.append(str(Path(__file__).parent.parent / "book_pipeline" / "scripts"))

from translate import (
    translate_text,
    TWO_PAGE_SUMMARY_DIR,
    PARAGRAPH_SUMMARY_DIR,
    TRANSLATION_DIR,
    TRANSLATION_FR_DIR,
    TRANSLATION_AR_DIR,
)


# ============================================================
# Fonction utilitaire (hors task) : écrire un fichier de traduction
# Définie avant le DAG pour être disponible dès le chargement du module.
# ============================================================

def _write_translation_file(
    output_path: Path,
    language_name: str,
    source_filename: str,
    summary_type: str,
    translated_text: str,
    original_text: str,
):
    """
    Écrit un fichier de traduction avec en-tête, traduction et original.
    """
    content = "\n".join([
        "=" * 60,
        f"TRADUCTION EN {language_name.upper()}",
        f"Source : {source_filename}",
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
    ])
    output_path.write_text(content, encoding="utf-8")
    print(f"    Sauvegardé → {output_path}")


@dag(
    dag_id="dag_translate",
    description="Traduit les résumés (deux pages + paragraphe) en français et en arabe avec Ollama",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["book_pipeline", "translation", "ollama"],
)
def dag_translate():

    @task
    def verify_summary_dirs():
        """
        Vérifie que les dossiers de résumés existent.

        Ce DAG dépend des sorties de :
        - DAG 4 (dag_summarize_two_pages) → book_pipeline/data/summaries/two_pages/
        - DAG 5 (dag_summarize_paragraph) → book_pipeline/data/summaries/paragraph/

        Si aucun des deux dossiers n'existe, on lève une erreur.
        Si seulement l'un existe, on continue avec ce qui est disponible.
        """

        found = []

        if TWO_PAGE_SUMMARY_DIR.exists() and any(TWO_PAGE_SUMMARY_DIR.glob("*.txt")):
            print(f"✓ Résumés deux pages trouvés : {TWO_PAGE_SUMMARY_DIR}")
            found.append("two_pages")
        else:
            print(f"⚠ Résumés deux pages absents : {TWO_PAGE_SUMMARY_DIR}")

        if PARAGRAPH_SUMMARY_DIR.exists() and any(PARAGRAPH_SUMMARY_DIR.glob("*.txt")):
            print(f"✓ Résumés paragraphe trouvés : {PARAGRAPH_SUMMARY_DIR}")
            found.append("paragraph")
        else:
            print(f"⚠ Résumés paragraphe absents : {PARAGRAPH_SUMMARY_DIR}")

        if not found:
            raise FileNotFoundError(
                "Aucun résumé disponible pour la traduction. "
                "Lance d'abord dag_summarize_two_pages (DAG 4) et/ou "
                "dag_summarize_paragraph (DAG 5)."
            )

        print(f"Types de résumés disponibles : {found}")
        return found

    @task
    def load_summaries(available_types: list) -> dict:
        """
        Charge le contenu des fichiers .txt de chaque dossier de résumés.

        Retourne un dictionnaire :
        {
            "two_pages": { "nom_fichier.txt": "texte...", ... },
            "paragraph": { "nom_fichier.txt": "texte...", ... },
        }

        Seuls les types disponibles (vérifiés par verify_summary_dirs) sont chargés.
        """

        all_summaries = {}

        dir_map = {
            "two_pages": TWO_PAGE_SUMMARY_DIR,
            "paragraph": PARAGRAPH_SUMMARY_DIR,
        }

        for summary_type in available_types:
            source_dir = dir_map[summary_type]
            summaries = {}

            for file_path in source_dir.glob("*.txt"):
                text = file_path.read_text(encoding="utf-8")
                summaries[file_path.name] = text
                print(f"  Chargé [{summary_type}] : {file_path.name} ({len(text)} chars)")

            all_summaries[summary_type] = summaries

        return all_summaries

    @task
    def translate_to_french(all_summaries: dict) -> dict:
        """
        Traduit tous les résumés chargés en français.

        Pour chaque fichier de chaque type de résumé, envoie le texte
        à Ollama avec la consigne de traduire en français.

        Retourne un dictionnaire :
        {
            "two_pages": { "nom_fichier.txt": "traduction FR...", ... },
            "paragraph": { "nom_fichier.txt": "traduction FR...", ... },
        }
        """

        french_translations = {}

        for summary_type, summaries in all_summaries.items():
            french_translations[summary_type] = {}

            for filename, text in summaries.items():
                print(f"  Traduction FR [{summary_type}] : {filename}")
                translated = translate_text(text, "français", "fr")
                french_translations[summary_type][filename] = translated
                print(f"    ✓ {len(translated)} caractères traduits.")

        return french_translations

    @task
    def translate_to_arabic(all_summaries: dict) -> dict:
        """
        Traduit tous les résumés chargés en arabe.

        Pour chaque fichier de chaque type de résumé, envoie le texte
        à Ollama avec la consigne de traduire en arabe.

        Note sur la qualité :
        gemma3:4b génère de l'arabe fonctionnel mais peut manquer
        de nuances. Pour une meilleure qualité, préférer aya:8b.

        Retourne un dictionnaire :
        {
            "two_pages": { "nom_fichier.txt": "ترجمة عربية...", ... },
            "paragraph": { "nom_fichier.txt": "ترجمة عربية...", ... },
        }
        """

        arabic_translations = {}

        for summary_type, summaries in all_summaries.items():
            arabic_translations[summary_type] = {}

            for filename, text in summaries.items():
                print(f"  Traduction AR [{summary_type}] : {filename}")
                translated = translate_text(text, "arabe", "ar")
                arabic_translations[summary_type][filename] = translated
                print(f"    ✓ {len(translated)} caractères traduits.")

        return arabic_translations

    @task
    def save_all_translations(
        all_summaries: dict,
        french_translations: dict,
        arabic_translations: dict,
    ):
        """
        Sauvegarde toutes les traductions dans les dossiers de sortie.

        Structure créée :
            book_pipeline/data/translations/
                fr/
                    <nom_livre>_two_pages_fr.txt
                    <nom_livre>_paragraph_fr.txt
                ar/
                    <nom_livre>_two_pages_ar.txt
                    <nom_livre>_paragraph_ar.txt

        Chaque fichier contient :
        - L'en-tête (langue, source, type)
        - Le texte traduit
        - Le texte original en référence

        Note : TRANSLATION_FR_DIR et TRANSLATION_AR_DIR sont importés
        en haut du module, pas redéfinis ici.
        """

        TRANSLATION_FR_DIR.mkdir(parents=True, exist_ok=True)
        TRANSLATION_AR_DIR.mkdir(parents=True, exist_ok=True)

        total_saved = 0

        for summary_type in all_summaries.keys():
            summaries = all_summaries.get(summary_type, {})
            fr_translations = french_translations.get(summary_type, {})
            ar_translations = arabic_translations.get(summary_type, {})

            for filename in summaries.keys():
                stem = Path(filename).stem
                original_text = summaries[filename]

                # Traduction française
                fr_text = fr_translations.get(filename, "")
                if fr_text:
                    out_path = TRANSLATION_FR_DIR / f"{stem}_{summary_type}_fr.txt"
                    _write_translation_file(
                        out_path, "français", filename, summary_type,
                        fr_text, original_text
                    )
                    total_saved += 1

                # Traduction arabe
                ar_text = ar_translations.get(filename, "")
                if ar_text:
                    out_path = TRANSLATION_AR_DIR / f"{stem}_{summary_type}_ar.txt"
                    _write_translation_file(
                        out_path, "arabe", filename, summary_type,
                        ar_text, original_text
                    )
                    total_saved += 1

        print(f"\n✓ {total_saved} fichier(s) de traduction sauvegardé(s) dans {TRANSLATION_DIR}")

    # -------------------------------------------------------
    # Définition du flux du DAG
    # -------------------------------------------------------

    available = verify_summary_dirs()
    summaries = load_summaries(available)

    # Les deux traductions sont indépendantes → exécution parallèle
    fr = translate_to_french(summaries)
    ar = translate_to_arabic(summaries)

    save_all_translations(summaries, fr, ar)


dag_translate()
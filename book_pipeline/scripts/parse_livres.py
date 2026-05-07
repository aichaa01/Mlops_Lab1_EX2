# ============================================================
# QUESTION 1 — Parsing des livres PDF / EPUB
#
# Outils utilisés :
# - Docling + LangChain (langchain-docling) pour parser les PDF localement
# - EbookLib + BeautifulSoup pour parser les EPUB localement
#
# Objectif :
# - Lire tous les fichiers dans data/inputs
# - Extraire le texte
# - Nettoyer légèrement
# - Sauvegarder dans data/parsed au format .txt
# ============================================================

from pathlib import Path

# Docling via LangChain
# Remarque : ExportType est défini dans langchain_docling.loader
from langchain_docling.loader import DoclingLoader, ExportType

# Docling (configuration avancée)
from docling.document_converter import DocumentConverter, PdfFormatOption
from docling.datamodel.base_models import InputFormat
from docling.datamodel.pipeline_options import PdfPipelineOptions
from docling.datamodel.accelerator_options import AcceleratorOptions, AcceleratorDevice

# Pour connaître le nombre de pages d’un PDF (utile pour éviter de dépasser la dernière page)
from pypdf import PdfReader

# EPUB
import ebooklib
from ebooklib import epub

# Nettoyage HTML (EPUB)
from bs4 import BeautifulSoup


# ============================================================
# Définition des chemins du projet
# ============================================================

# BASE_DIR = .../book_pipeline
BASE_DIR = Path(__file__).parent.parent

# Dossier où on met les fichiers originaux : PDF / EPUB
INPUT_DIR = BASE_DIR / "data" / "inputs"

# Dossier où on sauvegarde les textes extraits
OUTPUT_DIR = BASE_DIR / "data" / "parsed"


# ============================================================
# Outil : construir un convertisseur Docling optimisé pour PDF texte
# ============================================================

def _build_docling_converter_for_text_pdf() -> DocumentConverter:
    """
    Construit un convertisseur Docling configuré pour les PDF contenant déjà du texte.
    - OCR désactivé (inutile si le texte est extractible)
    - Tables désactivées (plus léger)
    - Threads limités pour réduire les pics RAM
    """

    # Configuration du matériel : CPU + peu de threads (stabilité / RAM)
    accelerator = AcceleratorOptions(num_threads=2, device=AcceleratorDevice.CPU)

    # Options PDF Docling
    pipeline_options = PdfPipelineOptions()
    pipeline_options.accelerator_options = accelerator

    # IMPORTANT : le PDF a beaucoup de texte => on n’a pas besoin de l’OCR
    pipeline_options.do_ocr = False

    # Optionnel : extraction de tables (souvent coûteux)
    pipeline_options.do_table_structure = False

    # Convertisseur final
    return DocumentConverter(
        format_options={
            InputFormat.PDF: PdfFormatOption(pipeline_options=pipeline_options)
        }
    )


# ============================================================
# Fonction 1 : Parser un PDF (avec batch de pages sécurisé)
# ============================================================

def parse_pdf_with_docling(file_path: Path) -> str:
    """
    Parse un fichier PDF localement avec Docling + LangChain.

    Stratégie :
    1) Déterminer le nombre total de pages du PDF (ex : 200 pages)
    2) Traiter le PDF par lots (batch) avec page_range
       -> évite les erreurs si on essaye d’aller au-delà de la dernière page
    3) Comme c’est un PDF texte : OCR désactivé (plus rapide)
    """

    converter = _build_docling_converter_for_text_pdf()

    # Lecture du nombre total de pages (ex : 200)
    num_pages = len(PdfReader(str(file_path)).pages)

    # Taille d’un lot de pages (tu peux ajuster : 20 / 25 / 50)
    batch_size = 25

    extracted_parts = []

    # IMPORTANT : ton test a montré que Docling attend un page_range 1-based (>= 1)
    start_page = 1

    while start_page <= num_pages:
        end_page = min(start_page + batch_size - 1, num_pages)

        # page_range inclusif : (start, end)
        page_range = (start_page, end_page)

        # Chargement via DoclingLoader
        # export_type=MARKDOWN : récupère un texte continu pour le lot
        loader = DoclingLoader(
            file_path=str(file_path),
            converter=converter,
            convert_kwargs={"page_range": page_range},
            export_type=ExportType.MARKDOWN,
        )

        try:
            docs = loader.load()

            # Normalement, MARKDOWN renvoie 1 document par fichier (ici, par lot)
            for doc in docs:
                if doc.page_content and doc.page_content.strip():
                    extracted_parts.append(doc.page_content.strip())

        except Exception as e:
            # Si un lot échoue, on l’affiche et on arrête le PDF (ou tu peux choisir de "continue")
            print(f"[WARN] Échec du lot pages {start_page}-{end_page} : {e}")
            break

        # Lot suivant
        start_page = end_page + 1

    # Texte final
    return "\n\n".join(extracted_parts)


# ============================================================
# Fonction 2 : Parser un EPUB avec EbookLib + BeautifulSoup
# ============================================================

def parse_epub(file_path: Path) -> str:
    """
    Parse un fichier EPUB localement.

    Un EPUB est composé de plusieurs fichiers HTML/XHTML.
    Stratégie :
    1) Lire le fichier EPUB
    2) Parcourir les sections HTML internes
    3) Enlever les balises HTML et garder le texte
    """

    book = epub.read_epub(file_path)

    extracted_sections = []

    for item in book.get_items():
        # On garde uniquement les documents (HTML/XHTML)
        if item.get_type() == ebooklib.ITEM_DOCUMENT:
            html_content = item.get_content()
            soup = BeautifulSoup(html_content, "html.parser")
            text = soup.get_text(separator="\n")

            if text.strip():
                extracted_sections.append(text.strip())

    return "\n\n".join(extracted_sections)


# ============================================================
# Fonction 3 : Nettoyer légèrement le texte
# ============================================================

def clean_text(text: str) -> str:
    """
    Nettoie légèrement le texte extrait :
    - supprime les espaces inutiles
    - supprime les lignes vides
    """

    lines = text.splitlines()
    cleaned_lines = []

    for line in lines:
        line = line.strip()
        if line:
            cleaned_lines.append(line)

    return "\n".join(cleaned_lines)


# ============================================================
# Fonction 4 : Sauvegarder le texte extrait dans un .txt
# ============================================================

def save_parsed_text(file_path: Path, text: str) -> None:
    """
    Sauvegarde le texte extrait dans data/parsed avec le même nom que le fichier source.
    """

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output_file = OUTPUT_DIR / f"{file_path.stem}.txt"
    output_file.write_text(text, encoding="utf-8")

    print(f"Fichier généré : {output_file}")


# ============================================================
# Fonction 5 : Fonction principale — traiter tous les documents
# ============================================================

def parse_documents():
    """
    Fonction principale du script.

    Étapes :
    1) Lire tous les fichiers dans data/inputs
    2) Détecter PDF ou EPUB
    3) Parser avec l’outil adapté
    4) Nettoyer le texte
    5) Sauvegarder en .txt dans data/parsed
    """

    supported_extensions = [".pdf", ".epub"]

    if not INPUT_DIR.exists():
        raise FileNotFoundError(
            f"Le dossier {INPUT_DIR} n'existe pas. "
            "Crée le dossier data/inputs et ajoute tes fichiers PDF/EPUB."
        )

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    print("Dossier d'entrée :", INPUT_DIR)
    print("Dossier de sortie :", OUTPUT_DIR)
    print("-" * 60)

    for file_path in INPUT_DIR.iterdir():

        if not file_path.is_file():
            continue

        extension = file_path.suffix.lower()

        if extension not in supported_extensions:
            print(f"Fichier ignoré : {file_path.name}")
            continue

        print(f"Parsing du document : {file_path.name}")

        try:
            if extension == ".pdf":
                raw_text = parse_pdf_with_docling(file_path)
            else:  # ".epub"
                raw_text = parse_epub(file_path)

            cleaned_text = clean_text(raw_text)
            save_parsed_text(file_path, cleaned_text)

            print(f"Traitement terminé : {file_path.name}")
            print("-" * 60)

        except Exception as e:
            print(f"Erreur avec le fichier : {file_path.name}")
            print(f"Détail de l'erreur : {e}")
            print("-" * 60)
            continue


# ============================================================
# Point d'entrée
# ============================================================

if __name__ == "__main__":
    parse_documents()

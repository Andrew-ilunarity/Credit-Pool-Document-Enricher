# -*- coding: utf-8 -*-
import os
import re
import json
import time
import hashlib
import warnings
from pathlib import Path
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import polars as pl
from rapidfuzz import process, fuzz
from tqdm import tqdm

# Приглушення внутрішніх застережень Polars / PyArrow
warnings.simplefilter(action='ignore', category=FutureWarning)

# ==============================================================================
# 1. КОНФІГУРАЦІЯ ТА ДОВІДНИКИ
# ==============================================================================
MAX_WORKERS = min(32, (os.cpu_count() or 4) * 2)
CHUNK_SIZE = 1024 * 1024  # 1 МБ для SHA256

# Визначення автоматичних шляхів відносно розташування скрипта
SCRIPT_DIR = Path(__file__).resolve().parent
INPUT_DIR = SCRIPT_DIR / "Input"
BASE_FOLDER_PATH = SCRIPT_DIR / "Base64"
OUTPUT_DIR = SCRIPT_DIR / "Output"
MAPPING_CACHE_FILE = SCRIPT_DIR / "column_mappings.json"

DOCUMENT_TYPES_MAP = {
    "Заявка": "other_credit_document",
    "Довідка - ITC": "other_credit_document",
    "Платіжне доручення": "payment_document",
    "Витяг ДФ-1": "factoring_document",
    "Кредитний договір": "credit_agreement",
    "Додаткова угода": "other_credit_document",
    "Розрахунок заборгованості МВ": "other_credit_document",
    "Розрахунок заборгованості ТП": "other_credit_document",
    "Розрахунок заборгованості": "other_credit_document",
    "Паспорт кредиту": "other_credit_document",
}
CANONICAL_NAMES = list(DOCUMENT_TYPES_MAP.keys())


# ==============================================================================
# 2. МЕНЕДЖЕР ПАМ'ЯТІ ТА ФУЗЗ-ПОШУКУ КОЛОНОК
# ==============================================================================
def load_column_mappings() -> dict:
    """Завантажує збережені співставлення колонок із JSON."""
    if MAPPING_CACHE_FILE.exists():
        try:
            with open(MAPPING_CACHE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_column_mappings(mapping: dict):
    """Зберігає оновлені співставлення колонок у JSON."""
    try:
        with open(MAPPING_CACHE_FILE, "w", encoding="utf-8") as f:
            json.dump(mapping, f, ensure_ascii=False, indent=4)
    except Exception as e:
        print(f"⚠️ Не вдалося зберегти кєш колонок: {e}")


def resolve_columns(actual_columns: list[str], required_targets: list[str]) -> dict[str, str]:
    """Автоматично через fuzzy/пам'ять або інтерактивно вручну зіставляє колонки."""
    memory_map = load_column_mappings()
    resolved = {}
    updated_memory = False

    cleaned_actual = [c.strip() for c in actual_columns]
    actual_map = {c.strip(): c for c in actual_columns}

    for target in required_targets:
        found_col = None

        if target in memory_map and memory_map[target] in cleaned_actual:
            found_col = actual_map[memory_map[target]]

        if not found_col:
            for act_clean in cleaned_actual:
                if act_clean.lower() == target.lower():
                    found_col = actual_map[act_clean]
                    memory_map[target] = act_clean
                    updated_memory = True
                    break

        if not found_col:
            match = process.extractOne(target, cleaned_actual, scorer=fuzz.WRatio)
            if match and match[1] >= 75:
                found_clean = match[0]
                print(f"🔍 [Fuzz-автовибір] Для '{target}' знайдено схожу колонку: '{found_clean}' ({int(match[1])}%)")
                confirm = input(
                    f"   Підтвердити використання '{found_clean}'? (y/n, за замовчуванням 'y'): ").strip().lower()
                if confirm in ("", "y", "yes", "так", "д"):
                    found_col = actual_map[found_clean]
                    memory_map[target] = found_clean
                    updated_memory = True

        if not found_col:
            print(f"\n⚠️ Не вдалося автоматично знайти колонку для: '{target}'")
            print("Доступні колонки у вашому файлі:")
            for idx, col_name in enumerate(actual_columns, 1):
                print(f"  [{idx}] {col_name}")

            while True:
                choice = input(f"Введіть номер колонки для '{target}': ").strip()
                if choice.isdigit() and 1 <= int(choice) <= len(actual_columns):
                    chosen_actual = actual_columns[int(choice) - 1]
                    found_col = chosen_actual
                    memory_map[target] = chosen_actual.strip()
                    updated_memory = True
                    break
                print("❌ Некоректний вибір, спробуйте ще раз.")

        resolved[target] = found_col

    if updated_memory:
        save_column_mappings(memory_map)

    return resolved


# ==============================================================================
# 3. ДОПОМІЖНІ ФУНКЦІЇ
# ==============================================================================
def match_document_name(name: str) -> str:
    """Fuzzy Matching назви документа з довідником (>= 80%)."""
    if not name or not str(name).strip():
        return ""
    match = process.extractOne(str(name).strip(), CANONICAL_NAMES, scorer=fuzz.WRatio)
    if match and match[1] >= 80:
        return match[0]
    return str(name).strip()


def get_file_stats(file_path: str):
    """Отримання назви, розширення, розміру та SHA256 хешу."""
    path_str = str(file_path).strip().strip('"')
    if not os.path.exists(path_str):
        return "", "", "", ""

    orig_name = os.path.basename(path_str)
    ext = os.path.splitext(orig_name)[1].lstrip(".").lower()

    try:
        size_bytes = os.path.getsize(path_str)
    except Exception:
        size_bytes = ""

    try:
        sha = hashlib.sha256()
        with open(path_str, "rb") as f:
            while True:
                data = f.read(CHUNK_SIZE)
                if not data:
                    break
                sha.update(data)
        sha_val = f"sd:{sha.hexdigest()}"
    except Exception:
        sha_val = ""

    return orig_name, ext, size_bytes, sha_val


def extract_pool_note(file_path: Path) -> str:
    """Витягує номер пулу з назви вхідного файлу."""
    match = re.search(r'(\d+)', file_path.stem)
    if match:
        return f"ПУЛ - {match.group(1)}"
    return f"ПУЛ - {file_path.stem}"


# ==============================================================================
# 4. ОСНОВНИЙ ПРОЦЕС
# ==============================================================================
def run_pipeline():
    print("=" * 60)
    print("      АВТОМАТИЗОВАНИЙ ЗБАГАЧУВАЧ ІСТОРІЇ ПУЛІВ (Polars Engine)")
    print("=" * 60)

    # Перевірка та створення потрібних папок
    INPUT_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    if not BASE_FOLDER_PATH.exists():
        raise FileNotFoundError(f"Папку з базою не знайдено за шляхом: {BASE_FOLDER_PATH}")

    # Отримання списку всіх .xlsx файлів у папці Input
    input_files = list(INPUT_DIR.glob("*.xlsx"))

    # Фільтруємо тимчасові файли Excel (які починаються з ~$)
    input_files = [f for f in input_files if not f.name.startswith("~$")]

    if not input_files:
        print(f"\n❌ У папці '{INPUT_DIR.name}' не знайдено жодного .xlsx файлу для обробки!")
        print(f"Будь ласка, покладіть файли у папку: {INPUT_DIR}")
        return

    total_files = len(input_files)
    print(f"\n📂 Знайдено файлів для обробки: {total_files}")

    # --------------------------------------------------------------------------
    # Читання бази даних один раз для всіх файлів (Оптимізація)
    # --------------------------------------------------------------------------
    print(f"\n📚 Зчитування та об'єднання файлів бази даних із папки {BASE_FOLDER_PATH.name}...")
    base_dfs = []

    for b_file in BASE_FOLDER_PATH.glob("*.xlsx"):
        if b_file.name.startswith("~$"):
            continue
        try:
            sheets_data = pl.read_excel(
                b_file,
                sheet_id=None,
                engine="calamine",
                schema_overrides={
                    "rnokpp_edrpou": pl.String,
                    "contract_number": pl.String,
                    "company": pl.String,
                    "Кредит": pl.String,
                    "Боржник": pl.String
                }
            )

            if isinstance(sheets_data, dict):
                for sheet_name, df_sheet in sheets_data.items():
                    if not df_sheet.is_empty():
                        base_dfs.append(
                            df_sheet.select(["rnokpp_edrpou", "contract_number", "company", "Кредит", "Боржник"]))
            elif isinstance(sheets_data, pl.DataFrame):
                if not sheets_data.is_empty():
                    base_dfs.append(
                        sheets_data.select(["rnokpp_edrpou", "contract_number", "company", "Кредит", "Боржник"]))

        except Exception as e:
            print(f"⚠️ Пропущено або помилка читання файлу бази {b_file.name}: {e}")

    if not base_dfs:
        raise FileNotFoundError(f"У папці {BASE_FOLDER_PATH} не знайдено валідних .xlsx файлів!")

    # Конкатенація всіх вкладок та нормалізація ключа в базі
    df_base_master = pl.concat(base_dfs, how="diagonal").with_columns(
        (
                pl.col("rnokpp_edrpou").cast(pl.String).str.strip_chars().str.to_uppercase() +
                "_" +
                pl.col("contract_number").cast(pl.String).str.strip_chars().str.to_uppercase()
        ).alias("temp_key")
    )
    print("✅ База даних успішно завантажена в оперативну пам'ять!")

    # --------------------------------------------------------------------------
    # ПАКЕТНА ОБРОБКА ФАЙЛІВ З INPUT
    # --------------------------------------------------------------------------
    start_total_time = time.time()
    processed_times = []

    for idx, input_file_path in enumerate(input_files, 1):
        file_start_time = time.time()
        pool_note = extract_pool_note(input_file_path)

        # Розрахунок таймінгу
        rem_files = total_files - idx
        if processed_times:
            avg_time = sum(processed_times) / len(processed_times)
            eta_seconds = int(avg_time * rem_files)
            eta_str = str(timedelta(seconds=eta_seconds))
        else:
            eta_str = "розраховується..."

        print("\n" + "=" * 60)
        print(f"📊 ПРОГРЕС: Обробка файла [{idx}/{total_files}] -> {input_file_path.name}")
        print(f"⏳ Залишилось файлів: {rem_files} | Орієнтовний час до кінця (ETA): {eta_str}")
        print("=" * 60)

        try:
            # ЕТАП 1: Читання та співставлення колонок
            df_raw = pl.read_excel(input_file_path, sheet_id=1, engine="calamine")
            required_targets = ["File Path", "КД", "Тип документа", "ІПН"]
            col_mapping = resolve_columns(df_raw.columns, required_targets)

            rename_dict = {v: k for k, v in col_mapping.items()}
            df_input = df_raw.rename(rename_dict).select(required_targets)

            df_input = df_input.with_columns([pl.col(col).cast(pl.String) for col in required_targets])

            df_input = df_input.with_columns([
                pl.col("ІПН").str.strip_chars().alias("ІПН"),
                pl.col("КД").str.strip_chars().alias("КД"),
                (
                        pl.col("ІПН").str.strip_chars().str.to_uppercase() +
                        "_" +
                        pl.col("КД").str.strip_chars().str.to_uppercase()
                ).alias("temp_key"),
                pl.col("Тип документа").map_elements(match_document_name, return_dtype=pl.String).alias("Назва")
            ])

            # ЕТАП 2: SHA256 та розміри
            paths_list = df_input["File Path"].to_list()
            orig_names, exts, size_bytes_list, sha_keys = [], [], [], []

            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                futures = {executor.submit(get_file_stats, p): i for i, p in enumerate(paths_list)}
                results_map = {}
                for future in tqdm(as_completed(futures), total=len(futures), desc="Файловий аналіз", unit="файл"):
                    results_map[futures[future]] = future.result()

                for i in range(len(paths_list)):
                    res = results_map[i]
                    orig_names.append(res[0])
                    exts.append(res[1])
                    size_bytes_list.append(res[2])
                    sha_keys.append(res[3])

            # ЕТАП 3: Таблиця 1
            df_file_1 = df_input.with_columns([
                pl.lit(None).cast(pl.String).alias("ID"),
                pl.lit("active").alias("Статус файлу"),
                pl.lit("local_disk_default").alias("Сховище"),
                pl.col("File Path").alias("Ключ/шлях у сховищі"),
                pl.col("File Path").alias("URL / URI"),
                pl.Series("Оригінал", orig_names),
                pl.Series("Розши", exts),
                pl.lit(None).cast(pl.String).alias("MIME t"),
                pl.Series("Розмір, байт", size_bytes_list),
                pl.Series("SHA256", sha_keys),
                pl.Series("Ключ дедуплікації", sha_keys),
                pl.lit(None).cast(pl.String).alias("Metada"),
                pl.lit(pool_note).alias("Нотатк")
            ]).select([
                "ID", "КД", "ІПН", "Назва", "Статус файлу", "Сховище", "Ключ/шлях у сховищі",
                "URL / URI", "Оригінал", "Розши", "MIME t", "Розмір, байт", "SHA256",
                "Ключ дедуплікації", "Metada", "Нотатк"
            ])

            file_1_path = OUTPUT_DIR / f"Файл_1_{input_file_path.stem}.xlsx"
            df_file_1.write_excel(file_1_path)

            # ЕТАП 4: Таблиця 2
            df_file_2_prep = df_input.with_columns([
                pl.lit(None).cast(pl.String).alias("ID"),
                pl.col("Назва").alias("Назва документа"),
                pl.lit(None).cast(pl.String).alias("Файл у сховищі"),
                pl.col("Назва").replace_strict(DOCUMENT_TYPES_MAP, default="other_credit_document").alias(
                    "Тип кредитного документа"),
                pl.lit("previous_creditor").alias("Джерело документа"),
                pl.lit(None).cast(pl.String).alias("Дата отримання"),
                pl.lit(None).cast(pl.String).alias("Legal Case"),
                pl.lit(None).cast(pl.String).alias("Зовнішній ID"),
                pl.lit(pool_note).alias("Нотатки")
            ])

            df_file_2 = df_file_2_prep.join(
                df_base_master.select(["temp_key", "company", "Кредит", "Боржник"]),
                on="temp_key",
                how="left"
            ).rename({"company": "Компанія"})

            df_file_2 = df_file_2.unique(subset=["temp_key", "Компанія", "Кредит", "Назва документа"])

            df_file_2 = df_file_2.select([
                "ID", "КД", "ІПН", "Назва документа", "Файл у сховищі", "Тип кредитного документа",
                "Джерело документа", "Дата отримання", "Компанія", "Кредит", "Legal Case",
                "Боржник", "Зовнішній ID", "Нотатки"
            ])

            file_2_path = OUTPUT_DIR / f"Файл_2_{input_file_path.stem}.xlsx"
            df_file_2.write_excel(file_2_path)

            elapsed_file = time.time() - file_start_time
            processed_times.append(elapsed_file)
            print(f"✅ Успішно опрацьовано за {elapsed_file:.1f} сек -> Збережено у Output")

        except Exception as e:
            print(f"❌ ПОМИЛКА під час обробки файла {input_file_path.name}: {e}")

    total_elapsed = str(timedelta(seconds=int(time.time() - start_total_time)))
    print("\n" + "=" * 60)
    print(f"🎉 УСІ {total_files} ФАЙЛІВ УСПІШНО ОПРАЦЬОВАНО!")
    print(f"⏱️ Загальний час виконання: {total_elapsed}")
    print("=" * 60)


if __name__ == "__main__":
    run_pipeline()
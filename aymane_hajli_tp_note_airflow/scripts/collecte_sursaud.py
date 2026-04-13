#!/usr/bin/env python3
from __future__ import annotations

import csv
import io
import json
import logging
import os
from datetime import datetime
from statistics import mean, stdev
from typing import Optional
from urllib.request import urlopen
from glob import glob

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger(__name__)

DATASETS_IAS = {
    "GRIPPE": "https://www.data.gouv.fr/api/1/datasets/r/35f46fbb-7a97-46b3-a93c-35a471033447",
    "GEA": "https://www.data.gouv.fr/api/1/datasets/r/6c415be9-4ebf-4af5-b0dc-9867bb1ec0e3",
}

COLS_OCCITANIE = ("Loc_Reg91", "Loc_Reg73")
HISTORICAL_COLS = (
    "Sais_2023_2024",
    "Sais_2022_2023",
    "Sais_2021_2022",
    "Sais_2020_2021",
    "Sais_2019_2020",
)

DUREE_INFECTIEUSE = {
    "GRIPPE": 5,
    "GEA": 3,
}


def safe_float(value: Optional[str]) -> Optional[float]:
    if value in (None, "", "NA"):
        return None
    try:
        return float(value.replace(",", "."))
    except ValueError:
        return None


def get_iso_week(date_str: str) -> Optional[str]:
    try:
        d = datetime.strptime(date_str, "%d-%m-%Y").date()
        year, week, _ = d.isocalendar()
        return f"{year}-S{week:02d}"
    except ValueError:
        return None


def download_csv_rows(url: str) -> list[dict[str, str]]:
    with urlopen(url, timeout=60) as response:
        content = response.read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(content), delimiter=";")
    return [row for row in reader]


def telecharger_csv_ias(url: str) -> list[dict[str, str]]:
    """Alias conforme a l'enonce (etape 4)."""
    return download_csv_rows(url)


def detect_target_week(rows: list[dict[str, str]], requested_week: Optional[str]) -> str:
    weeks = sorted(
        {
            week
            for row in rows
            if (week := get_iso_week(row.get("PERIODE", ""))) is not None
        }
    )
    if not weeks:
        raise ValueError("No valid PERIODE entries found in dataset")
    if requested_week and requested_week in weeks:
        return requested_week
    return weeks[-1]


def has_occitanie_values(rows: list[dict[str, str]]) -> bool:
    for row in rows:
        for col in COLS_OCCITANIE:
            if safe_float(row.get(col)) is not None:
                return True
    return False


def find_latest_week_with_values(rows: list[dict[str, str]], requested_week: Optional[str]) -> str:
    weeks = sorted(
        {
            week
            for row in rows
            if (week := get_iso_week(row.get("PERIODE", ""))) is not None
        }
    )
    if requested_week:
        candidate_rows = filter_rows_for_week(rows, requested_week)
        if candidate_rows and has_occitanie_values(candidate_rows):
            return requested_week

    for week in reversed(weeks):
        candidate_rows = filter_rows_for_week(rows, week)
        if candidate_rows and has_occitanie_values(candidate_rows):
            return week

    raise ValueError("No week contains usable Occitanie values")


def filter_rows_for_week(rows: list[dict[str, str]], week: str) -> list[dict[str, str]]:
    return [row for row in rows if get_iso_week(row.get("PERIODE", "")) == week]


def filtrer_semaine(rows: list[dict[str, str]], semaine: str) -> list[dict[str, str]]:
    """Alias conforme a l'enonce (etape 4)."""
    return filter_rows_for_week(rows, semaine)


def classify_ias(value_ias: float, seuil_min: Optional[float], seuil_max: Optional[float]) -> str:
    if seuil_max is not None and value_ias >= seuil_max:
        return "URGENCE"
    if seuil_min is not None and value_ias >= seuil_min:
        return "ALERTE"
    return "NORMAL"


def classify_zscore(z_score: Optional[float]) -> str:
    if z_score is None:
        return "NORMAL"
    if z_score >= 3.0:
        return "URGENCE"
    if z_score >= 1.5:
        return "ALERTE"
    return "NORMAL"


def final_status(status_ias: str, status_zscore: str) -> str:
    if "URGENCE" in (status_ias, status_zscore):
        return "URGENCE"
    if "ALERTE" in (status_ias, status_zscore):
        return "ALERTE"
    return "NORMAL"


def calculer_r0_simplifie(series_hebdomadaires: list[float], duree_infectieuse: int) -> Optional[float]:
    series_valides = [v for v in series_hebdomadaires if v is not None and v > 0]
    if len(series_valides) < 2:
        return None

    croissances = []
    for i in range(1, len(series_valides)):
        prev = series_valides[i - 1]
        curr = series_valides[i]
        croissances.append((curr - prev) / prev)

    if not croissances:
        return None

    taux_croissance_hebdo = mean(croissances)
    return round(max(0.0, 1 + (taux_croissance_hebdo * duree_infectieuse / 7)), 3)


def charger_historique_hebdomadaire(output_dir: str, syndrome: str) -> list[float]:
    valeurs: list[float] = []
    for path in sorted(glob(os.path.join(output_dir, "ias_*.json"))):
        try:
            with open(path, "r", encoding="utf-8") as f:
                payload = json.load(f)
        except (OSError, json.JSONDecodeError):
            continue

        resultats = payload.get("resultats", {})
        data_syndrome = resultats.get(syndrome, {})
        valeur_ias = data_syndrome.get("valeur_ias")
        if isinstance(valeur_ias, (float, int)):
            valeurs.append(float(valeur_ias))
    return valeurs


def aggregate_week(rows: list[dict[str, str]], syndrome: str, week: str, output_dir: str) -> dict:
    daily_occitanie_values: list[float] = []
    seuil_min_values: list[float] = []
    seuil_max_values: list[float] = []
    historical_values: dict[str, list[float]] = {col: [] for col in HISTORICAL_COLS}

    for row in rows:
        occitanie_components = [safe_float(row.get(col)) for col in COLS_OCCITANIE]
        occitanie_components = [v for v in occitanie_components if v is not None]
        if occitanie_components:
            daily_occitanie_values.append(mean(occitanie_components))

        min_saison = safe_float(row.get("MIN_Saison"))
        max_saison = safe_float(row.get("MAX_Saison"))
        if min_saison is not None:
            seuil_min_values.append(min_saison)
        if max_saison is not None:
            seuil_max_values.append(max_saison)

        for col in HISTORICAL_COLS:
            value = safe_float(row.get(col))
            if value is not None:
                historical_values[col].append(value)

    if not daily_occitanie_values:
        raise ValueError(f"No Occitanie values found for {syndrome} on {week}")

    valeur_ias = round(mean(daily_occitanie_values), 3)
    seuil_min = round(mean(seuil_min_values), 3) if seuil_min_values else None
    seuil_max = round(mean(seuil_max_values), 3) if seuil_max_values else None
    historical_means = [mean(v) for v in historical_values.values() if v]

    z_score: Optional[float] = None
    if len(historical_means) >= 3:
        sigma = stdev(historical_means)
        if sigma == 0:
            z_score = 0.0
        else:
            z_score = round((valeur_ias - mean(historical_means)) / sigma, 3)

    status_ias = classify_ias(valeur_ias, seuil_min, seuil_max)
    status_z = classify_zscore(z_score)
    historique_hebdo = charger_historique_hebdomadaire(output_dir, syndrome)
    historique_hebdo.append(valeur_ias)
    dernieres_4_valeurs = historique_hebdo[-4:]
    r0_estime = calculer_r0_simplifie(
        series_hebdomadaires=dernieres_4_valeurs,
        duree_infectieuse=DUREE_INFECTIEUSE.get(syndrome, 5),
    )

    return {
        "syndrome": syndrome,
        "semaine": week,
        "nb_jours_donnees": len(daily_occitanie_values),
        "valeur_ias": valeur_ias,
        "seuil_min_saison": seuil_min,
        "seuil_max_saison": seuil_max,
        "z_score": z_score,
        "statut_ias": status_ias,
        "statut_zscore": status_z,
        "statut_final": final_status(status_ias, status_z),
        "r0_estime": r0_estime,
        "duree_infectieuse_jours": DUREE_INFECTIEUSE.get(syndrome, 5),
        "base_r0_valeurs_hebdo": dernieres_4_valeurs,
        "historique_moyennes": {
            col: (round(mean(values), 3) if values else None)
            for col, values in historical_values.items()
        },
    }


def agreger_semaine(rows: list[dict[str, str]], syndrome: str, semaine: str, output_dir: str = "output") -> dict:
    """Alias conforme a l'enonce (etape 4)."""
    return aggregate_week(rows, syndrome, semaine, output_dir)


def sauvegarder_donnees(donnees: dict, semaine: str, output_dir: str) -> str:
    """Sauvegarde les donnees hebdomadaires IAS en JSON."""
    os.makedirs(output_dir, exist_ok=True)
    output_path = os.path.join(output_dir, f"ias_{semaine}.json")
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(
            {
                "collecte_le": datetime.utcnow().isoformat(),
                "source": "IAS data.gouv.fr",
                "resultats": donnees,
            },
            f,
            indent=2,
            ensure_ascii=False,
        )
    return output_path


def main() -> None:
    requested_week = os.environ.get("SEMAINE_CIBLE")
    output_dir = os.environ.get("OUTPUT_DIR", "output")

    all_rows = {syndrome: download_csv_rows(url) for syndrome, url in DATASETS_IAS.items()}
    # Use GRIPPE as reference week if SEMAINE_CIBLE is not set or missing.
    selected_week = find_latest_week_with_values(all_rows["GRIPPE"], requested_week)

    result_by_syndrome = {}
    for syndrome, rows in all_rows.items():
        rows_week = filter_rows_for_week(rows, selected_week)
        if not rows_week or not has_occitanie_values(rows_week):
            # Fallback to latest available week for this dataset.
            selected_for_dataset = find_latest_week_with_values(rows, None)
            rows_week = filter_rows_for_week(rows, selected_for_dataset)
            result_by_syndrome[syndrome] = aggregate_week(
                rows_week,
                syndrome,
                selected_for_dataset,
                output_dir,
            )
        else:
            result_by_syndrome[syndrome] = aggregate_week(
                rows_week,
                syndrome,
                selected_week,
                output_dir,
            )

    output_path = sauvegarder_donnees(result_by_syndrome, selected_week, output_dir)

    # Sortie explicite toleree pour Airflow/XCom parsing.
    print(f"COLLECTE_OK:{output_path}")
    for syndrome, data in result_by_syndrome.items():
        logger.info(
            "%s %s | IAS=%s | z=%s | R0=%s | statut=%s",
            syndrome,
            data["semaine"],
            data["valeur_ias"],
            data["z_score"],
            data["r0_estime"],
            data["statut_final"],
        )


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        logger.exception("Echec collecte_sursaud: %s", exc)
        raise

#!/usr/bin/env python3
from __future__ import annotations
"""
Calcul des indicateurs epidemiques IAS - ARS Occitanie.

Ce script lit le brut produit par collecte_sursaud.py (ias_<semaine>.json),
calcule/normalise les indicateurs (z-score, R0 simplifie, statuts), puis
genere un fichier indicateurs_<semaine>.json.
"""

import json
import logging
import os
from datetime import datetime
from glob import glob
from statistics import mean, stdev
from typing import Optional

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger(__name__)

DUREE_INFECTIEUSE_JOURS: dict[str, int] = {
    "GRIPPE": 5,
    "GEA": 3,
    "SG": 5,
    "BRONCHIO": 7,
    "COVID19": 7,
}


def safe_float(value: object) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        stripped = value.strip()
        if stripped in ("", "NA", "None", "null"):
            return None
        try:
            return float(stripped.replace(",", "."))
        except ValueError:
            return None
    return None


def classify_ias(valeur_ias: float, seuil_min: Optional[float], seuil_max: Optional[float]) -> str:
    if seuil_max is not None and valeur_ias >= seuil_max:
        return "URGENCE"
    if seuil_min is not None and valeur_ias >= seuil_min:
        return "ALERTE"
    return "NORMAL"


def classify_zscore(z_score: Optional[float], seuil_alerte: float = 1.5, seuil_urgence: float = 3.0) -> str:
    if z_score is None:
        return "NORMAL"
    if z_score >= seuil_urgence:
        return "URGENCE"
    if z_score >= seuil_alerte:
        return "ALERTE"
    return "NORMAL"


def merge_status(statut_ias: str, statut_zscore: str) -> str:
    if "URGENCE" in (statut_ias, statut_zscore):
        return "URGENCE"
    if "ALERTE" in (statut_ias, statut_zscore):
        return "ALERTE"
    return "NORMAL"


def compute_zscore(valeur_ias: float, historique_moyennes: dict[str, object]) -> tuple[Optional[float], int]:
    valeurs = [safe_float(v) for v in historique_moyennes.values()]
    valeurs_valides = [v for v in valeurs if v is not None]
    nb_saisons = len(valeurs_valides)
    if nb_saisons < 3:
        return None, nb_saisons

    sigma = stdev(valeurs_valides)
    if sigma == 0:
        return 0.0, nb_saisons

    z_score = (valeur_ias - mean(valeurs_valides)) / sigma
    return round(z_score, 3), nb_saisons


def calculer_zscore(valeur_actuelle: float, historique: list[float]) -> Optional[float]:
    """Alias conforme a l'enonce (etape 6)."""
    valeurs_valides = [v for v in historique if v is not None]
    if len(valeurs_valides) < 3:
        return None
    sigma = stdev(valeurs_valides)
    if sigma == 0:
        return 0.0
    return round((valeur_actuelle - mean(valeurs_valides)) / sigma, 3)


def compute_r0_simplifie(series_hebdo: list[float], duree_infectieuse_jours: int) -> Optional[float]:
    series_valides = [v for v in series_hebdo if v is not None and v > 0]
    if len(series_valides) < 2:
        return None

    croissances = []
    for idx in range(1, len(series_valides)):
        precedent = series_valides[idx - 1]
        courant = series_valides[idx]
        croissances.append((courant - precedent) / precedent)

    if not croissances:
        return None

    taux_croissance_hebdo = mean(croissances)
    r0 = 1 + (taux_croissance_hebdo * duree_infectieuse_jours / 7)
    return round(max(0.0, r0), 3)


def calculer_r0_simplifie(series_hebdomadaire: list[float], duree_infectieuse: int = 5) -> Optional[float]:
    """Alias conforme a l'enonce (etape 6)."""
    return compute_r0_simplifie(series_hebdomadaire, duree_infectieuse)


def classifier_statut_ias(
    valeur_ias: float,
    seuil_min: Optional[float],
    seuil_max: Optional[float],
) -> str:
    """Alias conforme a l'enonce (etape 6)."""
    return classify_ias(valeur_ias, seuil_min, seuil_max)


def classifier_statut_zscore(
    z_score: Optional[float],
    seuil_alerte_z: float = 1.5,
    seuil_urgence_z: float = 3.0,
) -> str:
    """Alias conforme a l'enonce (etape 6)."""
    return classify_zscore(z_score, seuil_alerte_z, seuil_urgence_z)


def classifier_statut_final(statut_ias: str, statut_zscore: str) -> str:
    """Alias conforme a l'enonce (etape 6)."""
    return merge_status(statut_ias, statut_zscore)


def discover_latest_week(raw_dir: str) -> str:
    files = sorted(glob(os.path.join(raw_dir, "ias_*.json")))
    if not files:
        raise FileNotFoundError(f"Aucun fichier ias_*.json trouve dans {raw_dir}")
    latest = os.path.basename(files[-1])
    return latest.replace("ias_", "").replace(".json", "")


def read_json_file(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"Fichier introuvable: {path}") from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f"JSON invalide: {path}") from exc


def load_weekly_history_from_raw(raw_dir: str, syndrome: str, target_week: str) -> list[float]:
    files = sorted(glob(os.path.join(raw_dir, "ias_*.json")))
    files += sorted(glob(os.path.join(raw_dir, "*", "*", "sursaud_*.json")))
    history: list[tuple[str, float]] = []
    for path in files:
        payload = read_json_file(path)
        data = payload.get("resultats", {}).get(syndrome, {})
        semaine = data.get("semaine")
        valeur_ias = safe_float(data.get("valeur_ias"))
        if semaine and valeur_ias is not None:
            history.append((semaine, valeur_ias))

    history_sorted = sorted(history, key=lambda x: x[0])
    valeurs = [val for week, val in history_sorted if week <= target_week]
    return valeurs[-4:]


def build_indicateurs_for_week(raw_payload: dict, raw_dir: str, week: str) -> list[dict]:
    resultats = raw_payload.get("resultats")
    if not isinstance(resultats, dict):
        raise ValueError("Champ 'resultats' manquant ou invalide dans le fichier brut")

    indicateurs: list[dict] = []
    for syndrome, data in resultats.items():
        valeur_ias = safe_float(data.get("valeur_ias"))
        if valeur_ias is None:
            logger.warning("Syndrome %s ignore: valeur_ias absente", syndrome)
            continue

        seuil_min = safe_float(data.get("seuil_min_saison"))
        seuil_max = safe_float(data.get("seuil_max_saison"))
        historique_moyennes = data.get("historique_moyennes", {})
        if not isinstance(historique_moyennes, dict):
            historique_moyennes = {}

        z_score, nb_saisons = compute_zscore(valeur_ias, historique_moyennes)
        statut_ias = classify_ias(valeur_ias, seuil_min, seuil_max)
        statut_zscore = classify_zscore(z_score)
        statut = merge_status(statut_ias, statut_zscore)

        duree_infectieuse = DUREE_INFECTIEUSE_JOURS.get(syndrome, 5)
        series_r0 = load_weekly_history_from_raw(raw_dir, syndrome, week)
        if valeur_ias not in series_r0:
            series_r0 = (series_r0 + [valeur_ias])[-4:]
        r0 = compute_r0_simplifie(series_r0, duree_infectieuse)

        indicateurs.append(
            {
                "semaine": week,
                "syndrome": syndrome,
                "valeur_ias": round(valeur_ias, 3),
                "z_score": z_score,
                "r0_estime": r0,
                "nb_saisons_reference": nb_saisons,
                "statut": statut,
                "statut_ias": statut_ias,
                "statut_zscore": statut_zscore,
                "seuil_min_saison": seuil_min,
                "seuil_max_saison": seuil_max,
                "duree_infectieuse_jours": duree_infectieuse,
                "base_r0_valeurs_hebdo": series_r0,
                "calcule_le": datetime.utcnow().isoformat(),
            }
        )

    return indicateurs


def save_indicateurs(indicateurs: list[dict], output_dir: str, week: str) -> str:
    os.makedirs(output_dir, exist_ok=True)
    path = os.path.join(output_dir, f"indicateurs_{week}.json")
    payload = {
        "semaine": week,
        "region": "Occitanie",
        "code_region": "76",
        "genere_le": datetime.utcnow().isoformat(),
        "nb_indicateurs": len(indicateurs),
        "indicateurs": indicateurs,
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    return path


def main() -> None:
    raw_dir = os.environ.get("RAW_DIR", "output")
    indicateurs_dir = os.environ.get("INDICATEURS_DIR", os.path.join("output", "indicateurs"))
    semaine = os.environ.get("SEMAINE_CIBLE") or discover_latest_week(raw_dir)
    raw_path = os.path.join(raw_dir, f"ias_{semaine}.json")

    logger.info("Lecture brut IAS: %s", raw_path)
    raw_payload = read_json_file(raw_path)
    indicateurs = build_indicateurs_for_week(raw_payload, raw_dir, semaine)
    if not indicateurs:
        raise ValueError(f"Aucun indicateur calcule pour la semaine {semaine}")

    output_path = save_indicateurs(indicateurs, indicateurs_dir, semaine)
    # Sortie explicite toleree pour Airflow/XCom parsing.
    print(f"INDICATEURS_OK:{output_path}")
    for item in indicateurs:
        logger.info(
            "%s %s | IAS=%s | z=%s | R0=%s | statut=%s",
            item["syndrome"],
            item["semaine"],
            item["valeur_ias"],
            item["z_score"],
            item["r0_estime"],
            item["statut"],
        )


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        logger.exception("Echec calcul_indicateurs: %s", exc)
        raise

from datetime import datetime, timedelta
import json
import logging
import os
import shutil
import sys

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)


def verifier_initialisation_bdd(**context) -> bool:
    """
    Verifie que l'initialisation SQL est bien appliquee :
    - 5 tables presentes
    - 5 syndromes de reference
    - 13 departements Occitanie
    """
    _ = context
    tables_attendues = {
        "syndromes",
        "departements",
        "donnees_hebdomadaires",
        "indicateurs_epidemiques",
        "rapports_ars",
    }

    hook = PostgresHook(postgres_conn_id="postgres_ars")
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'public'
                ORDER BY table_name;
                """
            )
            tables_trouvees = {row[0] for row in cur.fetchall()}

            missing_tables = tables_attendues - tables_trouvees
            if missing_tables:
                raise ValueError(f"Tables manquantes apres init: {sorted(missing_tables)}")

            cur.execute("SELECT COUNT(*) FROM syndromes;")
            nb_syndromes = cur.fetchone()[0]
            if nb_syndromes < 5:
                raise ValueError(f"Syndromes insuffisants: {nb_syndromes} < 5")

            cur.execute("SELECT COUNT(*) FROM departements;")
            nb_departements = cur.fetchone()[0]
            if nb_departements < 13:
                raise ValueError(f"Departements insuffisants: {nb_departements} < 13")

    logger.info("INIT_BDD_OK tables=%s syndromes=%s departements=%s", len(tables_trouvees), nb_syndromes, nb_departements)
    return True


def collecter_donnees_sursaud(**context) -> str:
    """
    Etape 4 : telecharge les CSV IAS et produit un JSON hebdomadaire.
    Retourne le chemin du fichier brut pour XCom.
    """
    semaine = f"{context['execution_date'].year}-S{context['execution_date'].isocalendar()[1]:02d}"
    archive_path = Variable.get("archive_base_path", default_var="/data/ars")
    output_dir = f"{archive_path}/raw"

    # Les scripts du projet sont montes dans /opt/airflow/scripts dans le conteneur.
    sys.path.insert(0, "/opt/airflow/scripts")
    from collecte_sursaud import (  # type: ignore
        DATASETS_IAS,
        agreger_semaine,
        find_latest_week_with_values,
        filtrer_semaine,
        has_occitanie_values,
        sauvegarder_donnees,
        telecharger_csv_ias,
    )

    resultats = {}
    for syndrome, url in DATASETS_IAS.items():
        rows_all = telecharger_csv_ias(url)
        rows_semaine = filtrer_semaine(rows_all, semaine)
        semaine_effective = semaine
        if not rows_semaine or not has_occitanie_values(rows_semaine):
            semaine_effective = find_latest_week_with_values(rows_all, None)
            rows_semaine = filtrer_semaine(rows_all, semaine_effective)

        resultats[syndrome] = agreger_semaine(
            rows=rows_semaine,
            syndrome=syndrome,
            semaine=semaine_effective,
            output_dir=output_dir,
        )

    chemin = sauvegarder_donnees(resultats, semaine, output_dir)
    logger.info("COLLECTE_OK:%s", chemin)
    return chemin


def archiver_local(**context) -> str:
    """
    Etape 5 : organise le fichier brut dans la structure archivee.
    Convention : /data/ars/raw/<annee>/<semaine>/sursaud_<semaine>.json
    """
    semaine = f"{context['execution_date'].year}-S{context['execution_date'].isocalendar()[1]:02d}"
    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]
    archive_base_path = Variable.get("archive_base_path", default_var="/data/ars")

    ti = context["task_instance"]
    chemin_source = ti.xcom_pull(task_ids="collecte.collecter_donnees_sursaud")
    if not chemin_source:
        # Fallback utile en mode `airflow tasks test` si XCom absent.
        chemin_source = f"{archive_base_path}/raw/ias_{semaine}.json"

    archive_dir = f"{archive_base_path}/raw/{annee}/{num_sem}"
    os.makedirs(archive_dir, exist_ok=True)

    chemin_dest = f"{archive_dir}/sursaud_{semaine}.json"
    shutil.copy2(chemin_source, chemin_dest)

    logger.info("ARCHIVE_OK:%s", chemin_dest)
    return chemin_dest


def verifier_archive(**context) -> bool:
    """Etape 5 : verifie presence et non-vacuite de l'archive."""
    semaine = f"{context['execution_date'].year}-S{context['execution_date'].isocalendar()[1]:02d}"
    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]
    archive_base_path = Variable.get("archive_base_path", default_var="/data/ars")

    chemin = f"{archive_base_path}/raw/{annee}/{num_sem}/sursaud_{semaine}.json"
    if not os.path.exists(chemin):
        raise FileNotFoundError(f"Archive manquante: {chemin}")

    taille = os.path.getsize(chemin)
    if taille == 0:
        raise ValueError(f"Archive vide: {chemin}")

    logger.info("ARCHIVE_VALIDE:%s (%s octets)", chemin, taille)
    return True


def calculer_indicateurs_epidemiques(**context) -> str:
    """
    Etape 6 : calcule z-score, R0 et statuts epidemiques pour la semaine.
    Lit l'archive brute de l'etape 5 et genere:
    /data/ars/indicateurs/indicateurs_<semaine>.json
    """
    semaine = f"{context['execution_date'].year}-S{context['execution_date'].isocalendar()[1]:02d}"
    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]
    archive_base_path = Variable.get("archive_base_path", default_var="/data/ars")
    raw_dir = f"{archive_base_path}/raw"
    raw_archive_path = f"{raw_dir}/{annee}/{num_sem}/sursaud_{semaine}.json"
    indicateurs_dir = f"{archive_base_path}/indicateurs"

    sys.path.insert(0, "/opt/airflow/scripts")
    from calcul_indicateurs import (  # type: ignore
        build_indicateurs_for_week,
        read_json_file,
        save_indicateurs,
    )

    raw_payload = read_json_file(raw_archive_path)
    indicateurs = build_indicateurs_for_week(raw_payload, raw_dir, semaine)
    if not indicateurs:
        raise ValueError(f"Aucun indicateur calcule pour {semaine}")

    chemin = save_indicateurs(indicateurs, indicateurs_dir, semaine)
    logger.info("INDICATEURS_OK:%s", chemin)
    return chemin


def inserer_donnees_postgres(**context) -> bool:
    """
    Etape 7 : persiste les donnees hebdomadaires et les indicateurs en PostgreSQL.
    Utilise ON CONFLICT DO UPDATE pour garantir l'idempotence.
    """
    semaine = f"{context['execution_date'].year}-S{context['execution_date'].isocalendar()[1]:02d}"
    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]
    archive_base_path = Variable.get("archive_base_path", default_var="/data/ars")

    ti = context["task_instance"]
    chemin_brut = ti.xcom_pull(task_ids="persistance_brute.archiver_local")
    chemin_indicateurs = ti.xcom_pull(task_ids="traitement.calculer_indicateurs_epidemiques")

    if not chemin_brut:
        chemin_brut = f"{archive_base_path}/raw/{annee}/{num_sem}/sursaud_{semaine}.json"
    if not chemin_indicateurs:
        chemin_indicateurs = f"{archive_base_path}/indicateurs/indicateurs_{semaine}.json"

    with open(chemin_brut, "r", encoding="utf-8") as f:
        donnees_brutes = json.load(f)
    with open(chemin_indicateurs, "r", encoding="utf-8") as f:
        indicateurs_payload = json.load(f)

    resultats = donnees_brutes.get("resultats", {})
    indicateurs = indicateurs_payload.get("indicateurs", [])

    sql_donnees = """
    INSERT INTO donnees_hebdomadaires
        (semaine, syndrome, valeur_ias, seuil_min_saison, seuil_max_saison, nb_jours_donnees)
    VALUES
        (%(semaine)s, %(syndrome)s, %(valeur_ias)s, %(seuil_min_saison)s, %(seuil_max_saison)s, %(nb_jours_donnees)s)
    ON CONFLICT (semaine, syndrome)
    DO UPDATE SET
        valeur_ias = EXCLUDED.valeur_ias,
        seuil_min_saison = EXCLUDED.seuil_min_saison,
        seuil_max_saison = EXCLUDED.seuil_max_saison,
        nb_jours_donnees = EXCLUDED.nb_jours_donnees,
        updated_at = CURRENT_TIMESTAMP;
    """

    sql_indicateurs = """
    INSERT INTO indicateurs_epidemiques
        (semaine, syndrome, valeur_ias, z_score, r0_estime, nb_saisons_reference, statut, statut_ias, statut_zscore)
    VALUES
        (%(semaine)s, %(syndrome)s, %(valeur_ias)s, %(z_score)s, %(r0_estime)s, %(nb_saisons_reference)s, %(statut)s, %(statut_ias)s, %(statut_zscore)s)
    ON CONFLICT (semaine, syndrome)
    DO UPDATE SET
        valeur_ias = EXCLUDED.valeur_ias,
        z_score = EXCLUDED.z_score,
        r0_estime = EXCLUDED.r0_estime,
        nb_saisons_reference = EXCLUDED.nb_saisons_reference,
        statut = EXCLUDED.statut,
        statut_ias = EXCLUDED.statut_ias,
        statut_zscore = EXCLUDED.statut_zscore,
        calcule_le = CURRENT_TIMESTAMP,
        updated_at = CURRENT_TIMESTAMP;
    """

    hook = PostgresHook(postgres_conn_id="postgres_ars")
    nb_donnees = 0
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            for syndrome, data in resultats.items():
                cur.execute(
                    sql_donnees,
                    {
                        # On persiste sur la semaine du run pour garder
                        # la coherence inter-tables et l'idempotence.
                        "semaine": semaine,
                        "syndrome": syndrome,
                        "valeur_ias": data.get("valeur_ias"),
                        "seuil_min_saison": data.get("seuil_min_saison"),
                        "seuil_max_saison": data.get("seuil_max_saison"),
                        "nb_jours_donnees": data.get("nb_jours_donnees", 0),
                    },
                )
                nb_donnees += 1

            for indicateur in indicateurs:
                cur.execute(sql_indicateurs, indicateur)
            conn.commit()

    logger.info(
        "INSERT_OK semaine=%s donnees=%s indicateurs=%s",
        semaine,
        nb_donnees,
        len(indicateurs),
    )
    return True


def evaluer_situation_epidemique(**context) -> str:
    """
    Etape 8 : lit les indicateurs en base et choisit la branche a executer.
    Priorite : URGENCE > ALERTE > NORMAL.
    """
    semaine = f"{context['execution_date'].year}-S{context['execution_date'].isocalendar()[1]:02d}"
    hook = PostgresHook(postgres_conn_id="postgres_ars")

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT statut, COUNT(DISTINCT syndrome) AS nb, ARRAY_AGG(DISTINCT syndrome) AS syndromes
                FROM indicateurs_epidemiques
                WHERE semaine = %s
                GROUP BY statut;
                """,
                (semaine,),
            )
            resultats = {row[0]: {"nb": row[1], "syndromes": row[2]} for row in cur.fetchall()}

    nb_urgence = resultats.get("URGENCE", {}).get("nb", 0)
    nb_alerte = resultats.get("ALERTE", {}).get("nb", 0)
    syndromes_urgence = resultats.get("URGENCE", {}).get("syndromes", []) or []
    syndromes_alerte = resultats.get("ALERTE", {}).get("syndromes", []) or []

    ti = context["task_instance"]
    ti.xcom_push(key="nb_urgence", value=nb_urgence)
    ti.xcom_push(key="nb_alerte", value=nb_alerte)
    ti.xcom_push(key="syndromes_urgence", value=syndromes_urgence)
    ti.xcom_push(key="syndromes_alerte", value=syndromes_alerte)

    logger.info(
        "EVAL_OK semaine=%s urgences=%s alertes=%s",
        semaine,
        nb_urgence,
        nb_alerte,
    )
    if nb_urgence > 0:
        return "declencher_alerte_ars"
    if nb_alerte > 0:
        return "envoyer_bulletin_surveillance"
    return "confirmer_situation_normale"


def declencher_alerte_ars(**context) -> None:
    """Action branche URGENCE."""
    syndromes = context["task_instance"].xcom_pull(
        task_ids="evaluer_situation_epidemique",
        key="syndromes_urgence",
    )
    logger.critical("ALERTE_ARS_DECLENCHEE syndromes=%s", syndromes)


def envoyer_bulletin_surveillance(**context) -> None:
    """Action branche ALERTE."""
    syndromes = context["task_instance"].xcom_pull(
        task_ids="evaluer_situation_epidemique",
        key="syndromes_alerte",
    )
    logger.warning("BULLETIN_SURVEILLANCE_ENVOYE syndromes=%s", syndromes)


def confirmer_situation_normale(**context) -> None:
    """Action branche NORMAL."""
    _ = context
    logger.info("SITUATION_NORMALE_CONFIRMEE aucune action supplementaire")


def generer_rapport_hebdomadaire(**context) -> bool:
    """
    Etape 9 : genere le rapport hebdomadaire JSON et le persiste.
    - sauvegarde fichier dans /data/ars/rapports/<annee>/<semaine>/
    - insertion / mise a jour dans rapports_ars
    """
    semaine = f"{context['execution_date'].year}-S{context['execution_date'].isocalendar()[1]:02d}"
    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]
    archive_base_path = Variable.get("archive_base_path", default_var="/data/ars")

    hook = PostgresHook(postgres_conn_id="postgres_ars")
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT syndrome, valeur_ias, z_score, r0_estime, statut, nb_saisons_reference
                FROM indicateurs_epidemiques
                WHERE semaine = %s
                ORDER BY
                    CASE statut
                        WHEN 'URGENCE' THEN 1
                        WHEN 'ALERTE' THEN 2
                        ELSE 3
                    END,
                    syndrome;
                """,
                (semaine,),
            )
            rows = cur.fetchall()

    if not rows:
        raise ValueError(f"Aucun indicateur disponible pour generer le rapport {semaine}")

    statuts = [row[4] for row in rows]
    if "URGENCE" in statuts:
        situation_globale = "URGENCE"
    elif "ALERTE" in statuts:
        situation_globale = "ALERTE"
    else:
        situation_globale = "NORMAL"

    syndromes_urgence = [row[0] for row in rows if row[4] == "URGENCE"]
    syndromes_alerte = [row[0] for row in rows if row[4] == "ALERTE"]

    recommandations_par_niveau = {
        "URGENCE": [
            "Activation du plan de reponse epidemique regional",
            "Renforcement de la surveillance et communication immediate ARS",
        ],
        "ALERTE": [
            "Surveillance renforcee des indicateurs sur les prochaines 48h",
            "Envoi d'un bulletin de surveillance aux partenaires de sante",
        ],
        "NORMAL": [
            "Maintien de la surveillance standard hebdomadaire",
        ],
    }

    rapport = {
        "semaine": semaine,
        "region": "Occitanie",
        "code_region": "76",
        "date_generation": datetime.utcnow().isoformat(),
        "situation_globale": situation_globale,
        "nb_syndromes_surveilles": len(rows),
        "syndromes_en_urgence": syndromes_urgence,
        "syndromes_en_alerte": syndromes_alerte,
        "indicateurs": [
            {
                "syndrome": row[0],
                "valeur_ias": row[1],
                "z_score": row[2],
                "r0_estime": row[3],
                "statut": row[4],
                "nb_saisons_reference": row[5],
            }
            for row in rows
        ],
        "recommandations": recommandations_par_niveau[situation_globale],
        "genere_par": "ars_epidemio_dag v1.0",
        "pipeline_version": "2.8",
    }

    rapport_dir = f"{archive_base_path}/rapports/{annee}/{num_sem}"
    os.makedirs(rapport_dir, exist_ok=True)
    chemin_local = f"{rapport_dir}/rapport_{semaine}.json"
    with open(chemin_local, "w", encoding="utf-8") as f:
        json.dump(rapport, f, ensure_ascii=False, indent=2)

    sql_rapport = """
    INSERT INTO rapports_ars
        (semaine, situation_globale, nb_depts_alerte, nb_depts_urgence, rapport_json, chemin_local)
    VALUES
        (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (semaine)
    DO UPDATE SET
        situation_globale = EXCLUDED.situation_globale,
        nb_depts_alerte = EXCLUDED.nb_depts_alerte,
        nb_depts_urgence = EXCLUDED.nb_depts_urgence,
        rapport_json = EXCLUDED.rapport_json,
        chemin_local = EXCLUDED.chemin_local,
        updated_at = CURRENT_TIMESTAMP;
    """
    # Le schema conserve nb_depts_* ; ici on stocke le nombre de syndromes en alerte/urgence.
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql_rapport,
                (
                    semaine,
                    situation_globale,
                    len(syndromes_alerte),
                    len(syndromes_urgence),
                    json.dumps(rapport, ensure_ascii=False),
                    chemin_local,
                ),
            )
            conn.commit()

    logger.info(
        "RAPPORT_OK semaine=%s situation=%s chemin=%s",
        semaine,
        situation_globale,
        chemin_local,
    )
    return True

default_args = {
    "owner": "ars-occitanie",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

with DAG(
    dag_id="ars_epidemio_dag",
    default_args=default_args,
    description="Pipeline surveillance épidémiologique ARS Occitanie",
    schedule_interval="0 6 * * 1",
    start_date=datetime(2024, 1, 1),
    catchup=True,
    max_active_runs=1,
    tags=["sante-publique", "epidemio", "docker-compose"],
) as dag:
    init_base_donnees = PostgresOperator(
        task_id="init_base_donnees",
        postgres_conn_id="postgres_ars",
        sql="sql/init_ars_epidemio.sql",
        autocommit=True,
    )
    verifier_init_bdd = PythonOperator(
        task_id="verifier_initialisation_bdd",
        python_callable=verifier_initialisation_bdd,
        provide_context=True,
    )

    with TaskGroup(group_id="collecte") as collecte_group:
        collecter = PythonOperator(
            task_id="collecter_donnees_sursaud",
            python_callable=collecter_donnees_sursaud,
            provide_context=True,
        )

    with TaskGroup(group_id="persistance_brute") as persistance_brute_group:
        archiver = PythonOperator(
            task_id="archiver_local",
            python_callable=archiver_local,
            provide_context=True,
        )
        verifier = PythonOperator(
            task_id="verifier_archive",
            python_callable=verifier_archive,
            provide_context=True,
        )
        archiver >> verifier

    with TaskGroup(group_id="traitement") as traitement_group:
        calculer = PythonOperator(
            task_id="calculer_indicateurs_epidemiques",
            python_callable=calculer_indicateurs_epidemiques,
            provide_context=True,
        )

    with TaskGroup(group_id="persistance_operationnelle") as persistance_op_group:
        inserer = PythonOperator(
            task_id="inserer_donnees_postgres",
            python_callable=inserer_donnees_postgres,
            provide_context=True,
        )

    evaluer = BranchPythonOperator(
        task_id="evaluer_situation_epidemique",
        python_callable=evaluer_situation_epidemique,
        provide_context=True,
    )

    alerte_ars = PythonOperator(
        task_id="declencher_alerte_ars",
        python_callable=declencher_alerte_ars,
        provide_context=True,
    )
    bulletin = PythonOperator(
        task_id="envoyer_bulletin_surveillance",
        python_callable=envoyer_bulletin_surveillance,
        provide_context=True,
    )
    normale = PythonOperator(
        task_id="confirmer_situation_normale",
        python_callable=confirmer_situation_normale,
        provide_context=True,
    )

    generer_rapport = PythonOperator(
        task_id="generer_rapport_hebdomadaire",
        python_callable=generer_rapport_hebdomadaire,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        provide_context=True,
    )

    (
        init_base_donnees
        >> verifier_init_bdd
        >> collecte_group
        >> persistance_brute_group
        >> traitement_group
        >> persistance_op_group
        >> evaluer
    )
    evaluer >> [alerte_ars, bulletin, normale] >> generer_rapport

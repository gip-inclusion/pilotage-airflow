from datetime import UTC, datetime

from airflow.sdk import DAG, CronTriggerTimetable, Variable, task

from dags.common import db, default_dag_args


NPS_CREATE_TABLE_SQL = """
DROP TABLE IF EXISTS {table_name};
CREATE TABLE {table_name}(
    "Date" TIMESTAMP,
    "Recommandation" DECIMAL(10,2),
    "Produit" VARCHAR(512)
);
"""

TALLY_PAGE_SIZE = 500  # maximum autorisé par l'API


def fetch_tally_submissions(form_id: str) -> tuple[list[dict], list[dict]]:
    import httpx

    # Borne fixe : les réponses soumises pendant la récupération ne décalent pas les pages
    end_date = datetime.now(UTC).isoformat()
    with httpx.Client(
        base_url="https://api.tally.so",
        headers={"Authorization": f"Bearer {Variable.get('TALLY_API_TOKEN')}"},
        timeout=30,
    ) as client:
        submissions, page = {}, 1
        while True:
            response = client.get(
                f"/forms/{form_id}/submissions",
                params={"page": page, "limit": TALLY_PAGE_SIZE, "filter": "completed", "endDate": end_date},
            )
            response.raise_for_status()
            data = response.json()
            submissions |= {s["id"]: s for s in data["submissions"]}
            if not data["hasMore"]:
                return data["questions"], list(submissions.values())
            page += 1


with DAG(
    "nps_gip",
    schedule=CronTriggerTimetable("40 1 * * *", timezone="Europe/Paris"),
    **default_dag_args(),
) as dag:

    @task
    def store_nps_emplois(**kwargs):
        import pandas as pd

        questions, submissions = fetch_tally_submissions(Variable.get("TALLY_NPS_EMPLOIS_FORM_ID"))

        nps_questions = [q for q in questions if q["type"] == "LINEAR_SCALE" and "recommand" in q["title"].lower()]
        active_count = sum(not q.get("isDeleted") for q in nps_questions)
        if active_count != 1:
            raise ValueError(f"Expected exactly one active NPS question, found {active_count}")
        # Les questions supprimées sont incluses pour conserver l'historique
        nps_question_ids = {q["id"] for q in nps_questions}

        nps = pd.DataFrame(
            [
                {"Date": s["submittedAt"], "Recommandation": r["answer"]}
                for s in submissions
                for r in s["responses"]
                if r["questionId"] in nps_question_ids and r["answer"] is not None
            ],
            columns=["Date", "Recommandation"],
        )
        if nps.empty:
            raise ValueError("No NPS answers returned by Tally")
        nps["Date"] = pd.to_datetime(nps["Date"], utc=True).dt.tz_convert("Europe/Paris").dt.tz_localize(None)
        nps["Recommandation"] = nps["Recommandation"].astype(float)
        nps["Produit"] = "Les Emplois de l'Inclusion"

        db.pg_store("gip_suivi_nps", nps, NPS_CREATE_TABLE_SQL)

    store_nps_emplois()

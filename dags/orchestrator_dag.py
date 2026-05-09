from airflow.sdk import dag
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from pendulum import datetime

# Import child DAGs
from dag_parse_livres import dag_parse_livres
from dag_extract_key_ideas import dag_extract_key_ideas
from dag_summarize_chapters import dag_summarize_chapters
from dag_summarize_two_pages import dag_summarize_two_pages
from dag_summarize_paragraph import dag_summarize_paragraph
from dag_tts import dag_tts
from dag_generate_question import dag_generate_question
from dag_translate import dag_translate


@dag(
    dag_id="orchestrate_parent_dag",
    start_date=datetime(2026, 5, 5, tz="Africa/Casablanca"),
    schedule="@weekly",
    catchup=False,
)
def orchestrate_parent_dag():

    # 1. Parse books DAG
    trigger_parse_dag = TriggerDagRunOperator(
        task_id="trigger_parse_dag",
        trigger_dag_id="dag_parse_livres",
        wait_for_completion=True,
    )

    # 2. Extract key ideas DAG
    trigger_key_ideas_dag = TriggerDagRunOperator(
        task_id="trigger_key_ideas_dag",
        trigger_dag_id="dag_extract_key_ideas",
        wait_for_completion=True,
    )

    # 3. Summarize chapters DAG
    trigger_summarize_chapters_dag = TriggerDagRunOperator(
        task_id="trigger_summarize_chapters_dag",
        trigger_dag_id="dag_summarize_chapters",
        wait_for_completion=True,
    )

    # 4. Summarize two pages DAG
    trigger_summarize_two_pages_dag = TriggerDagRunOperator(
        task_id="trigger_summarize_two_pages_dag",
        trigger_dag_id="dag_summarize_two_pages",
        wait_for_completion=True,
    )

    # 5. Summarize paragraph DAG
    trigger_summarize_paragraph_dag = TriggerDagRunOperator(
        task_id="trigger_summarize_paragraph_dag",
        trigger_dag_id="dag_summarize_paragraph",
        wait_for_completion=True,
    )

    # 6. Text-to-speech DAG
    trigger_tts_dag = TriggerDagRunOperator(
        task_id="trigger_tts_dag",
        trigger_dag_id="dag_tts",
        wait_for_completion=True,
    )

    # 7. Generate questions DAG
    trigger_generate_question_dag = TriggerDagRunOperator(
        task_id="trigger_generate_question_dag",
        trigger_dag_id="dag_generate_question",
        wait_for_completion=True,
    )

    # 8. Translate DAG
    trigger_translate_dag = TriggerDagRunOperator(
        task_id="trigger_translate_dag",
        trigger_dag_id="dag_translate",
        wait_for_completion=True,
    )

    # DAG dependencies (execution order)
    (
        trigger_parse_dag
        >> trigger_key_ideas_dag
        >> trigger_summarize_chapters_dag
        >> trigger_summarize_two_pages_dag
        >> trigger_summarize_paragraph_dag
        >> trigger_generate_question_dag
        >> trigger_translate_dag
        >> trigger_tts_dag
    )


orchestrate_parent_dag()
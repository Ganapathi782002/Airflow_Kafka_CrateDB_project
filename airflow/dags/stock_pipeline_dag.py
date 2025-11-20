from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.email import EmailOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 11, 17),
    'email': ['ganapathikannikeswaran@gmail.com'], # <-- Your email
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'stock_etl_pipeline',
    default_args=default_args,
    description='Daily Indian stock ETL pipeline',
    schedule_interval='@daily',
    catchup=False
) as dag:

    # Task 1: Run the producer script
    task_run_producer = BashOperator(
        task_id='run_producer',
        bash_command='python /opt/airflow/scripts/producer.py'
    )

    # Task 2: Run the consumer/loader script
    task_run_consumer_loader = BashOperator(
        task_id='run_consumer_loader',
        bash_command='python /opt/airflow/scripts/consumer_loader.py'
    )

    # Task 3: Create the PDF report
    task_create_pdf = BashOperator(
        task_id='create_pdf_report',
        bash_command='python /opt/airflow/scripts/export_to_pdf.py'
    )

    # Task 4: Send a success email with the PDF attachment
    task_send_success_email = EmailOperator(
        task_id='send_success_email',
        to=['ganapathikannikeswaran@gmail.com', 'muthukumaresannirmal@gmail.com','saisandeeppanta@gmail.com'],
        subject='Airflow: Stock Pipeline SUCCESS',
        html_content='<h3>Your daily stock pipeline ran successfully!</h3><p>Please find the daily report attached.</p>',
        files=['/opt/airflow/logs/stock_report.pdf']
    )

    # --- Define the NEW task dependencies ---
    task_run_producer >> task_run_consumer_loader >> task_create_pdf >> task_send_success_email
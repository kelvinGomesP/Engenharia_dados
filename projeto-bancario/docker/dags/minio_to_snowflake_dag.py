import os
import boto3
import snowflake.connector
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from dotenv import load_dotenv

# --- Carrega variáveis de ambiente ---
load_dotenv("/opt/airflow/.env")

# --- Configurações ---
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
BUCKET = os.getenv("MINIO_BUCKET")
LOCAL_DIR = "/tmp/minio_downloads"

SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
SNOWFLAKE_DB = os.getenv("SNOWFLAKE_DB")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA")

TABLES = ["clientes", "contas", "transacoes"]

# --- Função 1: Baixar arquivos do MinIO ---
def download_from_minio():
    os.makedirs(LOCAL_DIR, exist_ok=True)

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    local_files = {}
    print(f"[INFO] Buscando arquivos no bucket: {BUCKET}")

    for table in TABLES:
        prefix = f"{table}/"
        resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)
        objects = resp.get("Contents", [])
        if not objects:
            print(f"[WARN] Nenhum objeto encontrado para {prefix}")
            local_files[table] = []
            continue

        local_files[table] = []
        for obj in objects:
            key = obj["Key"]
            local_path = os.path.join(LOCAL_DIR, key.replace("/", "_"))
            s3.download_file(BUCKET, key, local_path)
            print(f"[OK] Download concluído: {key} → {local_path}")
            local_files[table].append(local_path)

    return local_files


# --- Função 2: Carregar para o Snowflake ---
def load_to_snowflake(**kwargs):
    ti = kwargs["ti"]
    local_files = ti.xcom_pull(task_ids="download_from_minio")

    if not local_files or not any(local_files.values()):
        print("[WARN] Nenhum arquivo encontrado no MinIO para carregar.")
        return

    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        account=SNOWFLAKE_ACCOUNT,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA,
    )
    cur = conn.cursor()
    print("[OK] Conexão com Snowflake estabelecida.")

    cur.execute(f"USE WAREHOUSE {SNOWFLAKE_WAREHOUSE}")

    for table, files in local_files.items():
        if not files:
            print(f"[INFO] Nenhum arquivo para {table}, pulando.")
            continue

        stage_name = f"{table}_stage"
        cur.execute(f"CREATE STAGE IF NOT EXISTS {stage_name};")
        print(f"[OK] Stage '{stage_name}' pronto.")

        for f in files:
            put_sql = f"PUT file://{f} @{stage_name}"
            print(f"[UPLOAD] {put_sql}")
            cur.execute(put_sql)

        # COPY INTO na coluna V (VARIANT)
        copy_sql = f"""
        COPY INTO {SNOWFLAKE_DB}.{SNOWFLAKE_SCHEMA}.{table} (V)
        FROM (
            SELECT $1
            FROM @{stage_name}
        )
        FILE_FORMAT = (TYPE = PARQUET);
        """
        print(f"[COPY] Executando COPY INTO para {table}...")
        cur.execute(copy_sql)
        print(f"[OK] Dados carregados na tabela {table}.")

        cur.execute(f"REMOVE @{stage_name};")
        print(f"[CLEANUP] Stage @{stage_name} limpo.")

    cur.close()
    conn.close()
    print("[DONE] Conexão com Snowflake encerrada.")


# --- DAG do Airflow ---
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="minio_para_snowflake_bancario",
    default_args=default_args,
    description="Carrega arquivos Parquet do MinIO para tabelas RAW no Snowflake",
    schedule_interval=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["banking", "snowflake", "minio"],
) as dag:
    task_download_from_minio = PythonOperator(
        task_id="download_from_minio",
        python_callable=download_from_minio,
    )

    task_load_to_snowflake = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=load_to_snowflake,
    )

    task_download_from_minio >> task_load_to_snowflake

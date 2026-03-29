import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Configurações padrão
default_args = {
    'owner': 'data-eng',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

dag = DAG(
    'sap_to_medallion_pipeline',
    default_args=default_args,
    description='Pipeline SAP → Bronze → Silver → Gold → Power BI',
    schedule_interval='0 2 * * *',  # Diariamente às 2 da manhã
    catchup=False,
    tags=['sap', 'medallion', 'bi'],
)

# ============ FUNÇÕES DE EXTRAÇÃO ============

def extract_from_sap():
    """Extrai dados do SAP e armazena em Bronze"""
    from modules.sap_connector import SAPConnector
    import pandas as pd
    
    print("🔵 Iniciando extração do SAP...")
    
    connector = SAPConnector()
    
    # Tabelas SAP para extrair
    tables_to_extract = [
        'EKKO',  # Compras - Cabeçalho
        'EKPO',  # Compras - Itens
        'VBAK',  # Vendas - Cabeçalho
        'VBAP',  # Vendas - Itens
        'MARA',  # Materiais
        'KNA1',  # Clientes
        'LFA1',  # Fornecedores
    ]
    
    for table in tables_to_extract:
        try:
            df = connector.extract_table(table)
            bronze_path = f'/data/bronze/{table}_{datetime.now().strftime("%Y%m%d_%H%M%S")}.parquet'
            df.to_parquet(bronze_path, index=False)
            print(f"✓ {table}: {len(df)} registros salvos em Bronze")
        except Exception as e:
            print(f"✗ Erro ao extrair {table}: {str(e)}")
    
    connector.close()

def extract_from_csv():
    """Alterna: Extrai dados de CSV se SAP não estiver disponível"""
    import pandas as pd
    import os
    
    print("🔵 Extração alternativa: CSV para Bronze...")
    
    csv_dir = '/data/input_csv'
    if os.path.exists(csv_dir):
        for file in os.listdir(csv_dir):
            if file.endswith('.csv'):
                df = pd.read_csv(os.path.join(csv_dir, file))
                bronze_path = f'/data/bronze/{file.replace(".csv", "")}_{datetime.now().strftime("%Y%m%d_%H%M%S")}.parquet'
                df.to_parquet(bronze_path, index=False)
                print(f"✓ {file}: convertido para Parquet em Bronze")

# ============ FUNÇÕES DE TRANSFORMAÇÃO ============

def transform_bronze_to_silver():
    """Transforma dados brutos (Bronze) em dados limpos (Silver)"""
    from modules.transformations import DataCleaner
    import os
    import pandas as pd
    
    print("🟡 Transformando Bronze → Silver...")
    
    cleaner = DataCleaner()
    bronze_dir = '/data/bronze'
    
    for file in os.listdir(bronze_dir):
        if file.endswith('.parquet'):
            df = pd.read_parquet(os.path.join(bronze_dir, file))
            
            # Aplicar transformações
            df = cleaner.remove_duplicates(df)
            df = cleaner.handle_nulls(df)
            df = cleaner.standardize_columns(df)
            df = cleaner.validate_types(df)
            
            silver_path = f'/data/silver/{file.replace(".parquet", "_cleaned.parquet")}'
            df.to_parquet(silver_path, index=False)
            print(f"✓ {file} transformado para Silver")

def aggregate_silver_to_gold():
    """Agrega dados Silver em métricas prontas para BI (Gold)"""
    from modules.aggregations import create_business_views
    import os
    import pandas as pd
    
    print("🟢 Agregando Silver → Gold...")
    
    silver_dir = '/data/silver'
    
    # Criar tabelas dimensionais e fatos
    create_business_views(silver_dir, '/data/gold')
    
    print("✓ Tabelas de negócio criadas em Gold")

def load_to_powerbi():
    """Carrega dados Gold para Power BI via API ou arquivo"""
    from modules.powerbi_connector import PowerBIConnector
    import os
    import pandas as pd
    
    print("📊 Carregando dados para Power BI...")
    
    gold_dir = '/data/gold'
    
    # Opção 1: Usar API Power BI
    try:
        connector = PowerBIConnector()
        for file in os.listdir(gold_dir):
            if file.endswith('.parquet'):
                df = pd.read_parquet(os.path.join(gold_dir, file))
                dataset_name = file.replace('.parquet', '')
                connector.push_data(dataset_name, df)
                print(f"✓ {dataset_name} carregado no Power BI")
    except Exception as e:
        print(f"⚠ Power BI API indisponível: {str(e)}")
        print("💾 Salvando em CSV para importação manual...")
        
        for file in os.listdir(gold_dir):
            if file.endswith('.parquet'):
                df = pd.read_parquet(os.path.join(gold_dir, file))
                csv_path = f'/data/export_powerbi/{file.replace(".parquet", ".csv")}'
                os.makedirs('/data/export_powerbi', exist_ok=True)
                df.to_csv(csv_path, index=False)
                print(f"✓ {file} exportado para {csv_path}")

# ============ OPERADORES AIRFLOW ============

# Extração
extract_sap = PythonOperator(
    task_id='extract_sap',
    python_callable=extract_from_sap,
    dag=dag,
)

extract_csv = PythonOperator(
    task_id='extract_csv_fallback',
    python_callable=extract_from_csv,
    dag=dag,
)

# Transformação
transform = PythonOperator(
    task_id='transform_bronze_to_silver',
    python_callable=transform_bronze_to_silver,
    dag=dag,
)

# Agregação
aggregate = PythonOperator(
    task_id='aggregate_silver_to_gold',
    python_callable=aggregate_silver_to_gold,
    dag=dag,
)

# Carregamento
load_bi = PythonOperator(
    task_id='load_to_powerbi',
    python_callable=load_to_powerbi,
    dag=dag,
)

# Data quality check
quality_check = BashOperator(
    task_id='data_quality_check',
    bash_command='python /opt/airflow/plugins/quality_checks.py',
    dag=dag,
)

# ============ DEPENDÊNCIAS ============

extract_sap >> transform >> aggregate >> quality_check >> load_bi

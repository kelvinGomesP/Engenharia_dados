import os
import json
import requests
from dotenv import load_dotenv
from pathlib import Path # Importe a biblioteca Path

# --- INÍCIO DA ALTERAÇÃO ---

# Encontra o diretório raiz do projeto (a pasta pai da pasta do script)
# e carrega o arquivo .env a partir de lá.
script_dir = Path(__file__).resolve().parent
project_root = script_dir.parent
dotenv_path = project_root / '.env'

print(f"Procurando arquivo .env em: {dotenv_path}")
load_dotenv(dotenv_path=dotenv_path)

# --- FIM DA ALTERAÇÃO ---

# Verifica se as variáveis essenciais foram carregadas
if not os.getenv("POSTGRES_DB") or not os.getenv("POSTGRES_HOST"):
    print("❌ Erro: Não foi possível carregar as variáveis do arquivo .env.")
    print("Verifique se o arquivo .env existe na pasta raiz do projeto.")
    exit()



# Constrói a configuração do conector em memória
connector_config = {
    "name": "postgres-connector",
    "config": {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        # Usa o nome do serviço Docker como hostname para o Debezium
        "database.hostname": "postgres",
        "database.port": os.getenv("POSTGRES_PORT"),
        "database.user": os.getenv("POSTGRES_USER"),
        "database.password": os.getenv("POSTGRES_PASSWORD"),
        "database.dbname": os.getenv("POSTGRES_DB"), # Agora será preenchido corretamente
        "topic.prefix": "banking_server", # Usando um valor fixo
        "table.include.list": "public.clientes,public.contas,public.transacoes",
        "plugin.name": "pgoutput"
    },
}

# Envia a requisição para a API do Debezium Connect
url = "http://localhost:8083/connectors"
headers = {"Content-Type": "application/json"}

print("\nEnviando configuração do conector para o Debezium Connect...")
response = requests.post(url, headers=headers, data=json.dumps(connector_config))

# Verifica e imprime o resultado
if response.status_code == 201:
    print("✅ Conector criado com sucesso!")
elif response.status_code == 409:
    print("⚠️  Conector 'postgres-connector' já existe.")
else:
    print(f"❌ Falha ao criar o conector ({response.status_code}): {response.text}")


import time
import psycopg2
from decimal import Decimal, ROUND_DOWN
from faker import Faker
import random
import argparse
import sys
import os
from dotenv import load_dotenv
from pathlib import Path

# Carrega as variáveis de ambiente do arquivo .env na raiz do projeto
script_dir = Path(__file__).resolve().parent
project_root = script_dir.parent
dotenv_path = project_root / '.env'
load_dotenv(dotenv_path=dotenv_path)

# Lê as variáveis e verifica se todas existem
db_config = {
    "host": os.getenv("POSTGRES_HOST"),
    "port": os.getenv("POSTGRES_PORT"),
    "dbname": os.getenv("POSTGRES_DB"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

if not all(db_config.values()):
    print("Erro: Verifique se o arquivo .env está na raiz do projeto e preenchido corretamente.")
    sys.exit(1)

# Configuração do projeto
NUM_CLIENTES = 10
CONTAS_POR_CLIENTE = 2
NUM_TRANSACOES = 50
MAX_VALOR_TRANSACAO = 1000.00
MOEDA = "BRL"
SALDO_INICIAL_MIN = Decimal("10.00")
SALDO_INICIAL_MAX = Decimal("1000.00")
SEGUNDOS_ESPERA = 2

# Configuração de execução (única vez vs. loop)
parser = argparse.ArgumentParser(description="Gerador de dados falsos para o banco de dados bancário.")
parser.add_argument("--once", action="store_true", help="Executa a geração de dados uma única vez e sai.")
args = parser.parse_args()
LOOP = not args.once

# Helpers
fake = Faker('pt_BR')

def random_money(min_val: Decimal, max_val: Decimal) -> Decimal:
    val = Decimal(str(random.uniform(float(min_val), float(max_val))))
    return val.quantize(Decimal("0.01"), rounding=ROUND_DOWN)

# Conexão com o Postgres
try:
    conn = psycopg2.connect(**db_config)
    conn.autocommit = True
    cur = conn.cursor()
    print("✅ Conexão com o PostgreSQL bem-sucedida!")
except psycopg2.OperationalError as e:
    print(f"❌ Erro ao conectar ao PostgreSQL: {e}")
    sys.exit(1)

# Lógica principal de geração
def run_iteration():
    """Limpa as tabelas e executa uma rodada de geração de dados."""

    # --- INÍCIO DA ALTERAÇÃO ---
    # Limpa todos os dados das tabelas antes de inserir novos.
    # RESTART IDENTITY reseta os contadores dos IDs (1, 2, 3...)
    # CASCADE apaga os registros em tabelas relacionadas automaticamente.
    print("Limpando tabelas existentes...")
    cur.execute("TRUNCATE TABLE clientes, contas, transacoes RESTART IDENTITY CASCADE;")
    # --- FIM DA ALTERAÇÃO ---

    # 1. Gerar clientes
    clientes_ids = []
    for _ in range(NUM_CLIENTES):
        cur.execute(
            "INSERT INTO clientes (primeiro_nome, sobrenome, email) VALUES (%s, %s, %s) RETURNING id",
            (fake.first_name(), fake.last_name(), fake.unique.email()),
        )
        clientes_ids.append(cur.fetchone()[0])
    
    # Limpa o cache de e-mails únicos do Faker para a próxima iteração no mesmo script
    fake.unique.clear()

    # 2. Gerar contas
    contas_ids = []
    # ... (o resto da função continua igual)
    for cliente_id in clientes_ids:
        for _ in range(CONTAS_POR_CLIENTE):
            cur.execute(
                "INSERT INTO contas (cliente_id, tipo_conta, saldo, moeda) VALUES (%s, %s, %s, %s) RETURNING id",
                (cliente_id, random.choice(["POUPANCA", "CORRENTE"]), random_money(SALDO_INICIAL_MIN, SALDO_INICIAL_MAX), MOEDA),
            )
            contas_ids.append(cur.fetchone()[0])

    # 3. Gerar transações
    for _ in range(NUM_TRANSACOES):
        tipo_transacao = random.choice(["DEPOSITO", "SAQUE", "TRANSFERENCIA"])
        conta_id = random.choice(contas_ids)
        conta_relacionada = None
        if tipo_transacao == "TRANSFERENCIA" and len(contas_ids) > 1:
            conta_relacionada = random.choice([c for c in contas_ids if c != conta_id])

        cur.execute(
            "INSERT INTO transacoes (conta_id, tipo_transacao, valor, conta_relacionada_id, status) VALUES (%s, %s, %s, %s, 'concluida')",
            (conta_id, tipo_transacao, random_money(Decimal("1.00"), Decimal(MAX_VALOR_TRANSACAO)), conta_relacionada),
        )
    print(f"✔️  Gerados {len(clientes_ids)} clientes, {len(contas_ids)} contas e {NUM_TRANSACOES} transações.")


# Loop principal de execução
try:
    iteration = 0
    while True:
        iteration += 1
        print(f"\n--- Iniciando iteração {iteration} ---")
        run_iteration()
        print(f"--- Iteração {iteration} finalizada ---")
        if not LOOP:
            break
        print(f"Aguardando {SEGUNDOS_ESPERA} segundos para a próxima iteração...")
        time.sleep(SEGUNDOS_ESPERA)

except KeyboardInterrupt:
    print("\nInterrompido pelo usuário. Encerrando de forma limpa...")

finally:
    print("Fechando conexão com o banco de dados.")
    cur.close()
    conn.close()
#!/usr/bin/env python3
"""
Consumidor Kafka -> MinIO Otimizado
Lê mensagens do Kafka (CDC via Debezium) e grava no MinIO em formato Parquet
"""

import boto3
from kafka import KafkaConsumer
import json
import pandas as pd
from datetime import datetime
import os
import sys
from dotenv import load_dotenv
from pathlib import Path
import logging
from botocore.exceptions import ClientError

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# ============================================================================
# CARREGAR VARIÁVEIS DE AMBIENTE
# ============================================================================
project_root = Path(__file__).resolve().parent.parent
dotenv_path = project_root / '.env'
load_dotenv(dotenv_path=dotenv_path)

# Validar variáveis obrigatórias
required_vars = {
    'KAFKA_BOOTSTRAP': os.getenv("KAFKA_BOOTSTRAP"),
    'KAFKA_GROUP': os.getenv("KAFKA_GROUP"),
    'MINIO_ENDPOINT': os.getenv("MINIO_ENDPOINT"),
    'MINIO_ROOT_USER': os.getenv("MINIO_ROOT_USER"),
    'MINIO_ROOT_PASSWORD': os.getenv("MINIO_ROOT_PASSWORD"),
    'MINIO_BUCKET': os.getenv("MINIO_BUCKET")
}

missing_vars = [var for var, value in required_vars.items() if not value]
if missing_vars:
    logger.error(f"❌ Variáveis de ambiente não encontradas: {', '.join(missing_vars)}")
    logger.error(f"   Verifique o arquivo .env em: {dotenv_path}")
    sys.exit(1)

# ============================================================================
# CONFIGURAÇÕES
# ============================================================================
KAFKA_BOOTSTRAP_SERVER = required_vars['KAFKA_BOOTSTRAP']
KAFKA_GROUP_ID = required_vars['KAFKA_GROUP']
MINIO_ENDPOINT = required_vars['MINIO_ENDPOINT']
MINIO_USER = required_vars['MINIO_ROOT_USER']
MINIO_PASSWORD = required_vars['MINIO_ROOT_PASSWORD']
MINIO_BUCKET = required_vars['MINIO_BUCKET']

KAFKA_TOPICS = [
    'banking_server.public.clientes',
    'banking_server.public.contas',
    'banking_server.public.transacoes'
]

BATCH_SIZE = 50  # Número de registros antes de gravar no MinIO
CONSUMER_TIMEOUT_MS = 10000  # Timeout para flush automático (10 segundos)

logger.info("=" * 70)
logger.info("🚀 INICIANDO CONSUMIDOR KAFKA -> MINIO")
logger.info("=" * 70)
logger.info(f"📍 Kafka Server: {KAFKA_BOOTSTRAP_SERVER}")
logger.info(f"📍 Consumer Group: {KAFKA_GROUP_ID}")
logger.info(f"📍 MinIO Endpoint: {MINIO_ENDPOINT}")
logger.info(f"📍 Bucket: {MINIO_BUCKET}")
logger.info(f"📍 Batch Size: {BATCH_SIZE} registros")
logger.info("=" * 70 + "\n")

# ============================================================================
# CONFIGURAR CLIENTE MINIO (S3)
# ============================================================================
try:
    s3 = boto3.client(
        's3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASSWORD,
        config=boto3.session.Config(signature_version='s3v4')
    )
    
    # Verificar/criar bucket
    try:
        s3.head_bucket(Bucket=MINIO_BUCKET)
        logger.info(f"✅ Bucket '{MINIO_BUCKET}' já existe e está acessível")
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == '404':
            logger.info(f"📦 Criando bucket '{MINIO_BUCKET}'...")
            s3.create_bucket(Bucket=MINIO_BUCKET)
            logger.info(f"✅ Bucket '{MINIO_BUCKET}' criado com sucesso")
        else:
            logger.error(f"❌ Erro ao acessar bucket: {e}")
            sys.exit(1)
            
except Exception as e:
    logger.error(f"❌ Erro ao conectar ao MinIO: {e}")
    sys.exit(1)

# ============================================================================
# CONFIGURAR CONSUMIDOR KAFKA
# ============================================================================
try:
    consumer = KafkaConsumer(
        *KAFKA_TOPICS,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVER,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id=KAFKA_GROUP_ID,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=CONSUMER_TIMEOUT_MS,
        max_poll_records=500,
        session_timeout_ms=30000,
        heartbeat_interval_ms=10000
    )
    logger.info(f"✅ Conectado ao Kafka. Inscrito nos tópicos:")
    for topic in KAFKA_TOPICS:
        logger.info(f"   - {topic}")
    logger.info("")
    
except Exception as e:
    logger.error(f"❌ Erro ao conectar ao Kafka: {e}")
    sys.exit(1)

# ============================================================================
# FUNÇÃO PARA GRAVAR NO MINIO
# ============================================================================
def write_to_minio(table_name, records):
    """
    Grava um lote de registros no MinIO em formato Parquet
    
    Args:
        table_name: Nome da tabela (clientes, contas, transacoes)
        records: Lista de dicionários com os dados
    """
    if not records:
        return
    
    try:
        # Criar DataFrame
        df = pd.DataFrame(records)
        
        # Gerar nomes de arquivo com particionamento por data
        date_str = datetime.now().strftime('%Y-%m-%d')
        timestamp_str = datetime.now().strftime("%H%M%S%f")
        
        local_file_path = f'/tmp/{table_name}_{timestamp_str}.parquet'
        s3_key = f'{table_name}/date={date_str}/{table_name}_{timestamp_str}.parquet'
        
        # Gravar localmente em Parquet
        df.to_parquet(local_file_path, engine='fastparquet', index=False, compression='snappy')
        
        # Upload para MinIO
        s3.upload_file(local_file_path, MINIO_BUCKET, s3_key)
        
        # Remover arquivo local
        os.remove(local_file_path)
        
        logger.info(f'✅ [{table_name}] {len(records):>3} registros -> s3://{MINIO_BUCKET}/{s3_key}')
        
    except Exception as e:
        logger.error(f"❌ Erro ao gravar dados da tabela '{table_name}': {e}")
        # Não interrompe o processo, apenas loga o erro

# ============================================================================
# FUNÇÃO PARA FLUSH DE TODOS OS BUFFERS
# ============================================================================
def flush_all_buffers(buffer):
    """
    Grava todos os dados pendentes nos buffers
    """
    if not any(buffer.values()):
        return
    
    logger.info("\n🔄 Fazendo flush dos buffers...")
    for topic, records in buffer.items():
        if records:
            table_name = topic.split('.')[-1]
            write_to_minio(table_name, records)
            buffer[topic] = []
    logger.info("✅ Flush concluído\n")

# ============================================================================
# LOOP PRINCIPAL DE CONSUMO
# ============================================================================
buffer = {topic: [] for topic in KAFKA_TOPICS}
message_count = {topic: 0 for topic in KAFKA_TOPICS}
last_flush_time = datetime.now()

logger.info("👂 Aguardando mensagens do Kafka...\n")

try:
    while True:
        # Consumir mensagens em batch
        messages = consumer.poll(timeout_ms=1000, max_records=500)
        
        if not messages:
            # Se não há mensagens e passou tempo suficiente, fazer flush
            time_since_flush = (datetime.now() - last_flush_time).total_seconds()
            if time_since_flush > 10 and any(buffer.values()):
                flush_all_buffers(buffer)
                last_flush_time = datetime.now()
            continue
        
        # Processar mensagens recebidas
        for topic_partition, records in messages.items():
            topic = topic_partition.topic
            
            for message in records:
                try:
                    payload = message.value.get("payload", {})
                    record = payload.get("after")
                    
                    # Ignorar operações de DELETE (after = null)
                    if record:
                        buffer[topic].append(record)
                        message_count[topic] += 1
                        
                        # Se atingiu o batch size, gravar no MinIO
                        if len(buffer[topic]) >= BATCH_SIZE:
                            table_name = topic.split('.')[-1]
                            write_to_minio(table_name, buffer[topic])
                            buffer[topic] = []
                            last_flush_time = datetime.now()
                            
                except Exception as e:
                    logger.error(f"❌ Erro ao processar mensagem do tópico '{topic}': {e}")
                    continue

except KeyboardInterrupt:
    logger.info("\n⚠️  Consumidor interrompido pelo usuário (Ctrl+C)")
    
except Exception as e:
    logger.error(f"\n❌ Erro fatal no consumidor: {e}")
    
finally:
    # Flush final de todos os buffers
    logger.info("\n🔄 Fazendo flush final dos buffers...")
    flush_all_buffers(buffer)
    
    # Estatísticas finais
    logger.info("\n" + "=" * 70)
    logger.info("📊 ESTATÍSTICAS FINAIS")
    logger.info("=" * 70)
    total_messages = sum(message_count.values())
    for topic, count in message_count.items():
        table_name = topic.split('.')[-1]
        logger.info(f"   {table_name:15s}: {count:>6,} mensagens processadas")
    logger.info(f"   {'TOTAL':15s}: {total_messages:>6,} mensagens")
    logger.info("=" * 70)
    
    # Fechar consumidor
    consumer.close()
    logger.info("\n✅ Consumidor encerrado com sucesso")
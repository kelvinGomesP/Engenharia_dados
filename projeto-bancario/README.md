1° docker-compose up -d airflow-postgres
2° docker-compose run --rm airflow-webserver airflow db migrate

3° docker-compose up -d


outro termina lpython /home/kelvin/engenharia_dados/projeto-bancario/consumer/kafka_to_minio.py
se der ruim docker-compose down -v

docker-compose restart airflow-scheduler airflow-webserver

dbt debug


Com certeza! Foi uma jornada incrível, passamos por todas as etapas de construção e depuração de um pipeline de dados completo. Fico feliz em documentar tudo para você.

Aqui está um resumo completo do que fizemos, estruturado como um README.md para o seu projeto.

Documentação: Pipeline de Dados Bancários (CDC com Debezium, Kafka, Airflow, MinIO e Snowflake)
1. Visão Geral do Projeto
Este projeto implementa um pipeline de dados moderno para captura de dados em tempo real (Change Data Capture - CDC) de um banco de dados transacional (PostgreSQL) para um Data Warehouse na nuvem (Snowflake). O objetivo é ter uma arquitetura robusta e escalável para análise de dados.


Banco de Dados Fonte: PostgreSQL

CDC e Streaming: Debezium, Kafka, Zookeeper

Data Lake (Landing Zone): MinIO

Data Warehouse: Snowflake

Orquestração: Apache Airflow

Transformação: dbt (Data Build Tool)

Infraestrutura: Docker e Docker Compose


Extração (Extract): O Debezium, rodando como um conector no Kafka Connect, monitora o banco PostgreSQL em tempo real. Qualquer INSERT, UPDATE ou DELETE é capturado.



Carga (Load - Parte 1): O Debezium publica essas alterações como mensagens no Kafka. Um consumidor Python (kafka_to_minio.py) lê essas mensagens e as salva como arquivos Parquet no MinIO, nosso Data Lake.

Carga (Load - Parte 2): O Airflow orquestra o processo. Uma DAG (minio_para_snowflake_bancario) é acionada (manualmente, por enquanto) para carregar os novos arquivos Parquet do MinIO para a camada RAW do Snowflake, usando colunas do tipo VARIANT.

Carga (Load - Parte 2): O Airflow orquestra o processo. Uma DAG (minio_para_snowflake_bancario) é acionada (manualmente, por enquanto) para carregar os novos arquivos Parquet do MinIO para a camada RAW do Snowflake, usando colunas do tipo VARIANT.


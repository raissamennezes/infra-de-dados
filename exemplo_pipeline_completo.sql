"""
Pipeline completo de dados: CDC → Bronze → Silver → Gold
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from datetime import datetime, timedelta
import json

default_args = {
    'owner': 'datalake',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'pipeline_completo_bronze_to_gold',
    default_args=default_args,
    description='Pipeline completo: CDC, Bronze, Silver, Gold, CKAN',
    schedule_interval='0 2 * * *',  # Todo dia às 2h da manhã
    catchup=False,
    tags=['datalake', 'cdc', 'spark']
)

# ============================================
# TAREFA 1: Verificar conectores Debezium
# ============================================

def check_debezium_connectors(**context):
    """Verifica se os conectores CDC estão ativos"""
    import requests
    
    debezium_url = "http://debezium-connect:8083"
    
    try:
        response = requests.get(f"{debezium_url}/connectors")
        connectors = response.json()
        
        print(f"✅ Conectores ativos: {connectors}")
        
        # Verificar status de cada conector
        for connector in connectors:
            status_response = requests.get(f"{debezium_url}/connectors/{connector}/status")
            status = status_response.json()
            print(f"📊 {connector}: {status['connector']['state']}")
            
            if status['connector']['state'] != 'RUNNING':
                raise Exception(f"❌ Conector {connector} não está RUNNING!")
        
        # Armazenar no XCom para próximas tarefas
        context['task_instance'].xcom_push(key='active_connectors', value=connectors)
        
    except Exception as e:
        print(f"❌ Erro ao verificar Debezium: {str(e)}")
        raise

check_debezium = PythonOperator(
    task_id='check_debezium_connectors',
    python_callable=check_debezium_connectors,
    dag=dag,
)

# ============================================
# TAREFA 2: Consumir dados do Kafka para Bronze
# ============================================

def kafka_to_bronze(**context):
    """Consome dados do Kafka e salva na camada Bronze do MinIO"""
    from kafka import KafkaConsumer
    import boto3
    from botocore.client import Config
    import json
    from datetime import datetime
    
    # Configurar cliente MinIO (compatível S3)
    s3_client = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin123',
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )
    
    # Configurar consumer Kafka
    consumer = KafkaConsumer(
        'postgres-server.public.vendas',  # Tópico de exemplo
        bootstrap_servers=['kafka:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='airflow-bronze-consumer',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=30000  # 30 segundos timeout
    )
    
    messages_batch = []
    message_count = 0
    
    print("📡 Consumindo mensagens do Kafka...")
    
    for message in consumer:
        messages_batch.append(message.value)
        message_count += 1
        
        # Processar em lotes de 100
        if len(messages_batch) >= 100:
            break
    
    consumer.close()
    
    if messages_batch:
        # Salvar no MinIO
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"vendas_{timestamp}.json"
        
        s3_client.put_object(
            Bucket='bronze',
            Key=f'vendas/{filename}',
            Body=json.dumps(messages_batch, indent=2)
        )
        
        print(f"✅ {message_count} mensagens salvas em bronze/vendas/{filename}")
        
        # Passar informações para próxima tarefa
        context['task_instance'].xcom_push(key='bronze_file', value=f'vendas/{filename}')
        context['task_instance'].xcom_push(key='message_count', value=message_count)
    else:
        print("⚠️  Nenhuma mensagem nova no Kafka")

ingest_kafka_to_bronze = PythonOperator(
    task_id='kafka_to_bronze',
    python_callable=kafka_to_bronze,
    dag=dag,
)

# ============================================
# TAREFA 3: Processar Bronze → Silver com Spark
# ============================================

bronze_to_silver_spark = BashOperator(
    task_id='bronze_to_silver',
    bash_command="""
    podman exec poc-spark-master spark-submit \
      --master spark://spark-master:7077 \
      --deploy-mode client \
      --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
      --conf spark.hadoop.fs.s3a.access.key=minioadmin \
      --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
      --conf spark.hadoop.fs.s3a.path.style.access=true \
      --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
      --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
      /opt/airflow/dags/spark_bronze_to_silver.py
    """,
    dag=dag,
)

# ============================================
# TAREFA 4: Processar Silver → Gold com Spark
# ============================================

silver_to_gold_spark = BashOperator(
    task_id='silver_to_gold',
    bash_command="""
    podman exec poc-spark-master spark-submit \
      --master spark://spark-master:7077 \
      --deploy-mode client \
      --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
      --conf spark.hadoop.fs.s3a.access.key=minioadmin \
      --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
      --conf spark.hadoop.fs.s3a.path.style.access=true \
      --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
      --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
      /opt/airflow/dags/spark_silver_to_gold.py
    """,
    dag=dag,
)

# ============================================
# TAREFA 5: Catalogar no CKAN
# ============================================

def publish_to_ckan(**context):
    """Publica dataset no CKAN para descoberta"""
    import requests
    from datetime import datetime
    
    ckan_url = "http://ckan:5000"
    api_key = "seu-api-key-aqui"  # Precisa gerar via CKAN UI
    
    # Buscar informações da tarefa anterior
    bronze_file = context['task_instance'].xcom_pull(
        task_ids='kafka_to_bronze', 
        key='bronze_file'
    )
    
    message_count = context['task_instance'].xcom_pull(
        task_ids='kafka_to_bronze', 
        key='message_count'
    )
    
    # Criar/atualizar dataset
    dataset = {
        "name": "vendas-processadas",
        "title": "Vendas Processadas - Gold Layer",
        "notes": f"Dataset processado com {message_count} registros",
        "author": "Pipeline Airflow",
        "maintainer": "Data Engineering Team",
        "tags": [
            {"name": "vendas"},
            {"name": "gold"},
            {"name": "analytics"}
        ],
        "resources": [
            {
                "name": "Vendas Agregadas",
                "url": f"http://minio:9000/gold/vendas_agregadas/",
                "format": "parquet",
                "description": "Vendas agregadas por dia e produto"
            }
        ]
    }
    
    try:
        # Tentar criar dataset (ou atualizar se já existe)
        response = requests.post(
            f"{ckan_url}/api/3/action/package_create",
            json=dataset,
            headers={"Authorization": api_key}
        )
        
        if response.status_code == 200:
            print("✅ Dataset criado/atualizado no CKAN")
        else:
            print(f"⚠️  Resposta CKAN: {response.text}")
            
    except Exception as e:
        print(f"⚠️  Erro ao publicar no CKAN: {str(e)}")
        print("💡 Certifique-se de gerar um API Key no CKAN e atualizar o código")

catalog_in_ckan = PythonOperator(
    task_id='publish_to_ckan',
    python_callable=publish_to_ckan,
    dag=dag,
)

# ============================================
# TAREFA 6: Validar qualidade dos dados
# ============================================

def validate_data_quality(**context):
    """Valida qualidade dos dados na camada Gold"""
    import boto3
    from botocore.client import Config
    import pandas as pd
    from io import BytesIO
    
    s3_client = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin123',
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )
    
    # Listar arquivos na camada Gold
    response = s3_client.list_objects_v2(
        Bucket='gold',
        Prefix='vendas_agregadas/'
    )
    
    if 'Contents' not in response:
        raise Exception("❌ Nenhum arquivo encontrado na camada Gold!")
    
    print(f"✅ Encontrados {len(response['Contents'])} arquivos na Gold")
    
    # Validações básicas
    total_size = sum(obj['Size'] for obj in response['Contents'])
    print(f"📊 Tamanho total: {total_size / (1024*1024):.2f} MB")
    
    # Aqui você pode adicionar mais validações:
    # - Schema validation
    # - Null checks
    # - Duplicate checks
    # - Business rules validation
    
    print("✅ Validação de qualidade concluída!")

validate_quality = PythonOperator(
    task_id='validate_data_quality',
    python_callable=validate_data_quality,
    dag=dag,
)

# ============================================
# TAREFA 7: Enviar notificação de conclusão
# ============================================

def send_completion_notification(**context):
    """Envia notificação de conclusão do pipeline"""
    from datetime import datetime
    
    execution_date = context['execution_date']
    dag_run = context['dag_run']
    
    message = f"""
    🎉 Pipeline Concluído com Sucesso!
    
    📅 Data de Execução: {execution_date}
    ⏱️  Duração: {dag_run.end_date - dag_run.start_date if dag_run.end_date else 'Em andamento'}
    
    ✅ Camadas Atualizadas:
       • Bronze: Dados brutos do CDC
       • Silver: Dados limpos e normalizados  
       • Gold: Dados agregados para análise
    
    📊 Próximos Passos:
       • Acesse Trino para queries: http://localhost:8082
       • Veja datasets no CKAN: http://localhost:5000
       • Monitore jobs no Spark: http://localhost:8080
    """
    
    print(message)
    
    # Aqui você pode integrar com:
    # - Slack
    # - Email
    # - Microsoft Teams
    # - PagerDuty
    # etc.

send_notification = PythonOperator(
    task_id='send_notification',
    python_callable=send_completion_notification,
    dag=dag,
)

# ============================================
# DEFINIR DEPENDÊNCIAS DO PIPELINE
# ============================================

check_debezium >> ingest_kafka_to_bronze >> bronze_to_silver_spark >> silver_to_gold_spark >> [validate_quality, catalog_in_ckan] >> send_notification
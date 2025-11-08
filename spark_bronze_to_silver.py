"""
Spark Job: Bronze → Silver
Limpa e normaliza dados da camada Bronze
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, regexp_replace, trim, upper
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
from datetime import datetime

# Criar SparkSession com configurações S3/MinIO
spark = SparkSession.builder \
    .appName("Bronze to Silver Transformation") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

print("=" * 60)
print("🔄 INICIANDO TRANSFORMAÇÃO: Bronze → Silver")
print("=" * 60)

try:
    # ============================================
    # 1. LER DADOS DA CAMADA BRONZE
    # ============================================
    
    print("\n📖 Lendo dados da camada Bronze...")
    
    # Ler todos os arquivos JSON da Bronze
    bronze_path = "s3a://bronze/vendas/"
    
    df_bronze = spark.read.json(bronze_path)
    
    print(f"✅ Registros lidos da Bronze: {df_bronze.count()}")
    print("\n📊 Schema original:")
    df_bronze.printSchema()
    
    # ============================================
    # 2. LIMPEZA E NORMALIZAÇÃO
    # ============================================
    
    print("\n🧹 Aplicando limpezas e transformações...")
    
    # Extrair campos do payload (estrutura Debezium)
    # Debezium envia: {before: null, after: {...dados...}, op: "c/u/d", ...}
    df_clean = df_bronze.select(
        col("after.id").cast(IntegerType()).alias("id"),
        col("after.produto").alias("produto"),
        col("after.cliente").alias("cliente"),
        col("after.valor").cast(DoubleType()).alias("valor"),
        col("after.data_venda").alias("data_venda"),
        col("op").alias("operacao"),  # c=create, u=update, d=delete
        col("ts_ms").alias("timestamp_cdc")
    )
    
    # Remover registros deletados (op='d')
    df_clean = df_clean.filter(col("operacao") != "d")
    
    # Normalizar strings
    df_clean = df_clean \
        .withColumn("produto", upper(trim(col("produto")))) \
        .withColumn("cliente", upper(trim(col("cliente"))))
    
    # Converter timestamp
    df_clean = df_clean \
        .withColumn("data_venda", to_timestamp(col("data_venda"), "yyyy-MM-dd HH:mm:ss"))
    
    # Remover valores nulos críticos
    df_clean = df_clean.filter(
        col("id").isNotNull() & 
        col("valor").isNotNull() & 
        col("valor") > 0
    )
    
    # ============================================
    # 3. DEDUPLICAÇÃO
    # ============================================
    
    print("\n🔍 Removendo duplicatas...")
    
    # Manter apenas a versão mais recente de cada registro
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, desc
    
    window_spec = Window.partitionBy("id").orderBy(desc("timestamp_cdc"))
    
    df_clean = df_clean \
        .withColumn("row_num", row_number().over(window_spec)) \
        .filter(col("row_num") == 1) \
        .drop("row_num", "operacao")
    
    print(f"✅ Registros após limpeza: {df_clean.count()}")
    
    # ============================================
    # 4. VALIDAÇÕES DE QUALIDADE
    # ============================================
    
    print("\n✓ Executando validações de qualidade...")
    
    # Contagem de nulos
    null_counts = df_clean.select([
        (col(c).isNull().cast("int")).alias(c) 
        for c in df_clean.columns
    ]).agg(*[
        sum(c).alias(c) for c in df_clean.columns
    ]).collect()[0].asDict()
    
    print("📊 Contagem de valores nulos:")
    for column, count in null_counts.items():
        if count > 0:
            print(f"   {column}: {count}")
    
    # Estatísticas básicas
    print("\n📈 Estatísticas da coluna 'valor':")
    df_clean.select("valor").describe().show()
    
    # ============================================
    # 5. ADICIONAR METADADOS
    # ============================================
    
    from pyspark.sql.functions import current_timestamp, lit
    
    df_silver = df_clean \
        .withColumn("processed_at", current_timestamp()) \
        .withColumn("layer", lit("silver")) \
        .withColumn("processing_version", lit("v1.0"))
    
    print("\n📊 Schema final da Silver:")
    df_silver.printSchema()
    
    # ============================================
    # 6. SALVAR NA CAMADA SILVER
    # ============================================
    
    print("\n💾 Salvando na camada Silver...")
    
    silver_path = "s3a://silver/vendas_normalized/"
    
    # Salvar como Parquet particionado por data
    df_silver.write \
        .mode("overwrite") \
        .partitionBy("data_venda") \
        .parquet(silver_path)
    
    print(f"✅ Dados salvos em: {silver_path}")
    
    # ============================================
    # 7. GERAR RELATÓRIO
    # ============================================
    
    print("\n" + "=" * 60)
    print("📊 RELATÓRIO DE PROCESSAMENTO")
    print("=" * 60)
    print(f"Registros Bronze:     {df_bronze.count()}")
    print(f"Registros Silver:     {df_silver.count()}")
    print(f"Taxa de limpeza:      {(1 - df_silver.count()/df_bronze.count())*100:.2f}%")
    print(f"Timestamp:            {datetime.now()}")
    print("=" * 60)
    
    # Salvar métricas
    metrics = {
        "records_bronze": df_bronze.count(),
        "records_silver": df_silver.count(),
        "processing_timestamp": str(datetime.now()),
        "status": "success"
    }
    
    metrics_df = spark.createDataFrame([metrics])
    metrics_df.write.mode("append").json("s3a://silver/metrics/")
    
    print("\n✅ Transformação Bronze → Silver concluída com sucesso!")

except Exception as e:
    print(f"\n❌ ERRO durante o processamento: {str(e)}")
    raise

finally:
    spark.stop()
    print("\n🛑 SparkSession finalizada")
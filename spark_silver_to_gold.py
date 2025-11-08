"""
Spark Job: Silver → Gold
Agrega e otimiza dados para análise de negócio
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as _sum, avg, count, max as _max, min as _min,
    date_trunc, year, month, dayofmonth, dayofweek,
    when, lit, round as _round
)
from datetime import datetime

# Criar SparkSession
spark = SparkSession.builder \
    .appName("Silver to Gold Transformation") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

print("=" * 60)
print("⚙️  INICIANDO TRANSFORMAÇÃO: Silver → Gold")
print("=" * 60)

try:
    # ============================================
    # 1. LER DADOS DA CAMADA SILVER
    # ============================================
    
    print("\n📖 Lendo dados da camada Silver...")
    
    silver_path = "s3a://silver/vendas_normalized/"
    df_silver = spark.read.parquet(silver_path)
    
    print(f"✅ Registros lidos da Silver: {df_silver.count()}")
    
    # ============================================
    # 2. CRIAR DIMENSÕES DE TEMPO
    # ============================================
    
    print("\n📅 Criando dimensões de tempo...")
    
    df_with_time = df_silver \
        .withColumn("ano", year(col("data_venda"))) \
        .withColumn("mes", month(col("data_venda"))) \
        .withColumn("dia", dayofmonth(col("data_venda"))) \
        .withColumn("dia_semana", dayofweek(col("data_venda"))) \
        .withColumn("data_completa", date_trunc("day", col("data_venda")))
    
    # ============================================
    # 3. AGREGAÇÃO: VENDAS POR DIA E PRODUTO
    # ============================================
    
    print("\n📊 Agregando vendas por dia e produto...")
    
    vendas_dia_produto = df_with_time.groupBy(
        "data_completa",
        "produto",
        "ano",
        "mes",
        "dia"
    ).agg(
        count("id").alias("qtd_vendas"),
        _sum("valor").alias("valor_total"),
        avg("valor").alias("valor_medio"),
        _max("valor").alias("maior_venda"),
        _min("valor").alias("menor_venda")
    ).withColumn(
        "valor_medio", _round(col("valor_medio"), 2)
    ).withColumn(
        "valor_total", _round(col("valor_total"), 2)
    )
    
    print(f"✅ Agregações por dia/produto: {vendas_dia_produto.count()} registros")
    
    # Salvar
    gold_path_dia_produto = "s3a://gold/vendas_por_dia_produto/"
    vendas_dia_produto.write \
        .mode("overwrite") \
        .partitionBy("ano", "mes") \
        .parquet(gold_path_dia_produto)
    
    print(f"✅ Dados salvos em: {gold_path_dia_produto}")
    
    # ============================================
    # 4. AGREGAÇÃO: VENDAS POR CLIENTE
    # ============================================
    
    print("\n👥 Agregando vendas por cliente...")
    
    vendas_cliente = df_with_time.groupBy("cliente").agg(
        count("id").alias("total_compras"),
        _sum("valor").alias("valor_total_gasto"),
        avg("valor").alias("ticket_medio"),
        _max("data_venda").alias("ultima_compra"),
        _min("data_venda").alias("primeira_compra")
    ).withColumn(
        "ticket_medio", _round(col("ticket_medio"), 2)
    ).withColumn(
        "valor_total_gasto", _round(col("valor_total_gasto"), 2)
    )
    
    # Classificar clientes
    vendas_cliente = vendas_cliente.withColumn(
        "segmento",
        when(col("valor_total_gasto") >= 10000, "VIP")
        .when(col("valor_total_gasto") >= 5000, "Premium")
        .when(col("valor_total_gasto") >= 1000, "Regular")
        .otherwise("Novo")
    )
    
    print(f"✅ Agregações por cliente: {vendas_cliente.count()} clientes")
    
    # Salvar
    gold_path_cliente = "s3a://gold/vendas_por_cliente/"
    vendas_cliente.write \
        .mode("overwrite") \
        .parquet(gold_path_cliente)
    
    print(f"✅ Dados salvos em: {gold_path_cliente}")
    
    # ============================================
    # 5. AGREGAÇÃO: RANKING DE PRODUTOS
    # ============================================
    
    print("\n🏆 Criando ranking de produtos...")
    
    ranking_produtos = df_with_time.groupBy("produto").agg(
        count("id").alias("total_vendas"),
        _sum("valor").alias("receita_total"),
        count("cliente").alias("clientes_unicos")
    ).withColumn(
        "receita_total", _round(col("receita_total"), 2)
    ).orderBy(col("receita_total").desc())
    
    # Adicionar posição no ranking
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number
    
    window_spec = Window.orderBy(col("receita_total").desc())
    ranking_produtos = ranking_produtos.withColumn(
        "posicao_ranking", 
        row_number().over(window_spec)
    )
    
    print(f"✅ Ranking de produtos: {ranking_produtos.count()} produtos")
    
    # Salvar
    gold_path_ranking = "s3a://gold/ranking_produtos/"
    ranking_produtos.write \
        .mode("overwrite") \
        .parquet(gold_path_ranking)
    
    print(f"✅ Dados salvos em: {gold_path_ranking}")
    
    # ============================================
    # 6. AGREGAÇÃO: MÉTRICAS MENSAIS
    # ============================================
    
    print("\n📆 Agregando métricas mensais...")
    
    metricas_mensais = df_with_time.groupBy("ano", "mes").agg(
        count("id").alias("total_transacoes"),
        _sum("valor").alias("receita_mensal"),
        avg("valor").alias("ticket_medio_mensal"),
        count("cliente").alias("clientes_ativos")
    ).withColumn(
        "receita_mensal", _round(col("receita_mensal"), 2)
    ).withColumn(
        "ticket_medio_mensal", _round(col("ticket_medio_mensal"), 2)
    ).orderBy("ano", "mes")
    
    print(f"✅ Métricas mensais: {metricas_mensais.count()} meses")
    
    # Salvar
    gold_path_mensal = "s3a://gold/metricas_mensais/"
    metricas_mensais.write \
        .mode("overwrite") \
        .partitionBy("ano") \
        .parquet(gold_path_mensal)
    
    print(f"✅ Dados salvos em: {gold_path_mensal}")
    
    # ============================================
    # 7. AGREGAÇÃO: ANÁLISE POR DIA DA SEMANA
    # ============================================
    
    print("\n📊 Analisando vendas por dia da semana...")
    
    vendas_dia_semana = df_with_time.groupBy("dia_semana").agg(
        count("id").alias("total_vendas"),
        _sum("valor").alias("receita_total"),
        avg("valor").alias("ticket_medio")
    ).withColumn(
        "receita_total", _round(col("receita_total"), 2)
    ).withColumn(
        "ticket_medio", _round(col("ticket_medio"), 2)
    ).withColumn(
        "dia_semana_nome",
        when(col("dia_semana") == 1, "Domingo")
        .when(col("dia_semana") == 2, "Segunda")
        .when(col("dia_semana") == 3, "Terça")
        .when(col("dia_semana") == 4, "Quarta")
        .when(col("dia_semana") == 5, "Quinta")
        .when(col("dia_semana") == 6, "Sexta")
        .when(col("dia_semana") == 7, "Sábado")
    ).orderBy("dia_semana")
    
    print(f"✅ Análise por dia da semana: {vendas_dia_semana.count()} dias")
    
    # Salvar
    gold_path_dia_semana = "s3a://gold/vendas_por_dia_semana/"
    vendas_dia_semana.write \
        .mode("overwrite") \
        .parquet(gold_path_dia_semana)
    
    print(f"✅ Dados salvos em: {gold_path_dia_semana}")
    
    # ============================================
    # 8. CRIAR DATASET CONSOLIDADO (FACT TABLE)
    # ============================================
    
    print("\n📦 Criando tabela fato consolidada...")
    
    fact_vendas = df_with_time.select(
        col("id").alias("venda_id"),
        col("produto"),
        col("cliente"),
        col("valor"),
        col("data_completa").alias("data"),
        col("ano"),
        col("mes"),
        col("dia"),
        col("dia_semana"),
        col("processed_at")
    )
    
    # Salvar particionado
    gold_path_fact = "s3a://gold/fact_vendas/"
    fact_vendas.write \
        .mode("overwrite") \
        .partitionBy("ano", "mes") \
        .parquet(gold_path_fact)
    
    print(f"✅ Tabela fato salva em: {gold_path_fact}")
    
    # ============================================
    # 9. GERAR RELATÓRIO FINAL
    # ============================================
    
    print("\n" + "=" * 60)
    print("📊 RELATÓRIO DE PROCESSAMENTO - GOLD LAYER")
    print("=" * 60)
    
    print("\n📈 Datasets criados:")
    print(f"  • Vendas por Dia/Produto:  {vendas_dia_produto.count():,} registros")
    print(f"  • Vendas por Cliente:      {vendas_cliente.count():,} clientes")
    print(f"  • Ranking de Produtos:     {ranking_produtos.count():,} produtos")
    print(f"  • Métricas Mensais:        {metricas_mensais.count():,} meses")
    print(f"  • Análise Dia da Semana:   {vendas_dia_semana.count():,} dias")
    print(f"  • Tabela Fato:             {fact_vendas.count():,} registros")
    
    # Mostrar top 5 produtos
    print("\n🏆 Top 5 Produtos (por receita):")
    ranking_produtos.select("posicao_ranking", "produto", "receita_total", "total_vendas").show(5, truncate=False)
    
    # Mostrar distribuição por segmento
    print("\n👥 Distribuição de Clientes por Segmento:")
    vendas_cliente.groupBy("segmento").count().orderBy("segmento").show()
    
    print("\n✅ Transformação Silver → Gold concluída com sucesso!")
    print(f"⏰ Timestamp: {datetime.now()}")
    print("=" * 60)
    
    # Salvar métricas finais
    metrics = {
        "processing_timestamp": str(datetime.now()),
        "total_products": ranking_produtos.count(),
        "total_customers": vendas_cliente.count(),
        "total_transactions": fact_vendas.count(),
        "status": "success"
    }
    
    metrics_df = spark.createDataFrame([metrics])
    metrics_df.write.mode("append").json("s3a://gold/metrics/")

except Exception as e:
    print(f"\n❌ ERRO durante o processamento: {str(e)}")
    import traceback
    traceback.print_exc()
    raise

finally:
    spark.stop()
    print("\n🛑 SparkSession finalizada")
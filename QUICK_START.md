# ⚡ Quick Start - PoC Data Lakehouse em 5 Minutos

## 🎯 Objetivo

Subir rapidamente uma infraestrutura completa de Data Lakehouse com CDC, processamento e análise usando Docker.

---

### Instalar Docker (se necessário)

```bash
# Ubuntu/Debian
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh
sudo usermod -aG docker $USER
# Fazer logout e login novamente

# Verificar instalação
docker --version
docker compose version
```

---

## 🚀 Passos para Iniciar

### 1️⃣ Preparar Ambiente (2 min)

```bash
# Criar diretório do projeto
mkdir poc-datalake && cd poc-datalake

# Baixar/copiar todos os arquivos para este diretório:
# - docker-compose.yml
# - start-poc.sh
# - stop-poc.sh
# - setup-trino-config.sh
# - populate-sample-data.sh
# - setup-debezium-connectors.sh
# - test-infrastructure.sh
# - monitor.sh

# Dar permissão de execução
chmod +x *.sh
```

### 2️⃣ Configurar Trino (30 seg)

```bash
./setup-trino-config.sh
```

### 3️⃣ Iniciar Infraestrutura (3-5 min)

```bash
# Opção 1: Com Make (recomendado)
make init  # Inicia tudo + popula dados + configura CDC

# Opção 2: Manual
./start-poc.sh
```

**☕ Aguarde 5-7 minutos** enquanto todos os serviços sobem.

### 4️⃣ Popular Dados (opcional se usou `make init`)

```bash
./populate-sample-data.sh
```

### 5️⃣ Configurar CDC (opcional se usou `make init`)

```bash
./setup-debezium-connectors.sh
```

### 6️⃣ Validar (30 seg)

```bash
# Opção 1: Com Make
make test

# Opção 2: Ver status
docker compose ps
```

---

## ✅ Pronto! Acessar Serviços

| Serviço | URL | Usuário | Senha |
|---------|-----|---------|-------|
| **Airflow** | http://localhost:8084 | admin | admin123 |
| **MinIO Console** | http://localhost:9001 | minioadmin | minioadmin123 |
| **Spark Master** | http://localhost:8080 | - | - |
| **CKAN** | http://localhost:5000 | admin | admin123 |
| **Trino** | http://localhost:8082 | - | - |
| **Debezium** | http://localhost:8083 | - | - |

---

## 🧪 Testar CDC (Captura de Mudanças)

### Inserir dados no PostgreSQL:

```bash
docker exec poc-postgres psql -U postgres -d transacional << EOF
INSERT INTO clientes (nome, email, cidade, estado) 
VALUES ('Teste CDC', 'teste@cdc.com', 'Brasília', 'DF');
EOF
```

### Ver mensagens no Kafka:

```bash
docker exec poc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic postgres-server.public.clientes \
  --from-beginning \
  --max-messages 5
```

**Você deve ver a mudança capturada em tempo real!** 🎉

---

## 🔍 Consultar Dados com Trino

### Instalar CLI do Trino:

```bash
wget https://repo1.maven.org/maven2/io/trino/trino-cli/435/trino-cli-435-executable.jar -O trino
chmod +x trino
```

### Conectar e consultar:

```bash
./trino --server localhost:8082
```

**Exemplos de queries:**

```sql
-- Ver catálogos
SHOW CATALOGS;

-- Ver tabelas do PostgreSQL
SHOW TABLES FROM postgresql.public;

-- Query simples
SELECT * FROM postgresql.public.clientes LIMIT 5;

-- Query federada (join entre bancos diferentes!)
SELECT 
    c.nome AS cliente,
    p.nome AS produto,
    v.valor
FROM postgresql.public.clientes c
JOIN postgresql.public.vendas v ON c.id = v.cliente_id
JOIN sqlserver.dbo.produtos p ON p.id = v.produto_id
LIMIT 10;
```

---

## 📊 Monitorar em Tempo Real

```bash
# Monitoramento contínuo
./monitor.sh

# Ou com Make
make monitor
```

---

## 🎯 Próximos Passos

### 1. Executar Pipeline Completo no Airflow

1. Acesse: http://localhost:8084 (admin/admin123)
2. Ative a DAG `pipeline_completo_bronze_to_gold`
3. Clique em "Trigger DAG"
4. Acompanhe a execução no Graph View

### 2. Visualizar Dados no MinIO

1. Acesse: http://localhost:9001 (minioadmin/minioadmin123)
2. Navegue pelos buckets: `bronze`, `silver`, `gold`
3. Veja os arquivos processados

### 3. Explorar com Spark

```bash
# Entrar no Spark Master
docker exec -it poc-spark-master bash

# Iniciar PySpark
pyspark --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
        --conf spark.hadoop.fs.s3a.access.key=minioadmin \
        --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
        --conf spark.hadoop.fs.s3a.path.style.access=true

# Ler dados do MinIO
df = spark.read.parquet("s3a://silver/vendas_normalized/")
df.show(10)
```

### 4. Catalogar no CKAN

1. Acesse: http://localhost:5000 (admin/admin123)
2. Crie Organizações
3. Publique Datasets
4. Adicione Recursos (links para MinIO)

---

## 🛑 Parar Infraestrutura

```bash
# Opção 1: Parar mantendo dados
./stop-poc.sh

# Opção 2: Com Make
make stop

# Opção 3: Remover TUDO (incluindo dados)
make clean
```

---

## 📚 Documentação Completa

Para guias detalhados, veja:

- [README.md](README.md) - Documentação completa
- [TROUBLESHOOTING.md](TROUBLESHOOTING.md) - Resolução de problemas
- Queries Trino: `queries_trino_exemplos.sql`
- DAGs Airflow: `exemplo_pipeline_completo.py`
- Jobs Spark: `spark_bronze_to_silver.py` e `spark_silver_to_gold.py`

---

## 🆘 Problemas?

### Permissão negada ao usar Docker:

```bash
# Adicionar seu usuário ao grupo docker
sudo usermod -aG docker $USER

# Fazer logout e login novamente, ou
newgrp docker
```

### Serviço não inicia:

```bash
# Ver logs
docker compose logs [serviço]
# Exemplo: docker compose logs kafka

# Ver status
docker compose ps

# Reiniciar serviço específico
docker compose restart [serviço]
```

### Porta já em uso:

Edite `docker-compose.yml` e mude a porta conflitante.

### Memória insuficiente:

```bash
# Ver uso
free -h
docker stats

# Reduzir recursos no docker-compose.yml
# ou adicionar swap
```

### Container reiniciando:

```bash
# Ver logs detalhados
docker logs poc-[serviço] --tail 100

# Verificar saúde
docker inspect poc-[serviço] | grep -A 10 Health
```

---

## 💡 Dicas Rápidas

### Comandos Make úteis:

```bash
make help           # Ver todos os comandos
make status         # Status de todos os serviços
make logs-kafka     # Logs do Kafka
make kafka-topics   # Listar tópicos Kafka
make psql           # Conectar ao PostgreSQL
make sqlcmd         # Conectar ao SQL Server
make mongosh        # Conectar ao MongoDB
make health         # Verificar saúde
make urls           # Mostrar todas as URLs
```

### Atalhos importantes:

```bash
# Ver conectores Debezium
curl http://localhost:8083/connectors | python3 -m json.tool

# Ver tópicos Kafka
docker exec poc-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Estatísticas rápidas
docker stats --no-stream

# Ver logs de um serviço
docker compose logs -f kafka

# Reiniciar um serviço
docker compose restart kafka
```

---

## 🎉 Sucesso!

Você agora tem uma infraestrutura completa de Data Lakehouse rodando!

**O que você tem:**

- ✅ CDC em tempo real (Debezium + Kafka)
- ✅ Processamento de dados (Spark)
- ✅ Data Lake em camadas (MinIO: Bronze/Silver/Gold)
- ✅ Consulta federada (Trino)
- ✅ Catálogo de dados (CKAN)
- ✅ Orquestração (Airflow)
- ✅ Dados de exemplo populados
- ✅ Pipelines prontos para executar

**Explore, experimente e aprenda!** 🚀
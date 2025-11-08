# 🔧 Guia de Troubleshooting - PoC Data Lakehouse

## 📋 Índice

1. [Problemas Gerais](#problemas-gerais)
2. [Bancos de Dados](#bancos-de-dados)
3. [Kafka e Debezium](#kafka-e-debezium)
4. [Spark](#spark)
5. [MinIO](#minio)
6. [Trino](#trino)
7. [CKAN](#ckan)
8. [Airflow](#airflow)
9. [Rede e Conectividade](#rede-e-conectividade)
10. [Performance](#performance)

---

## Problemas Gerais

### ❌ Containers não iniciam

**Sintomas:**
- Containers ficam em estado `Exited` ou `Restarting`
- Erro ao executar `podman-compose up`

**Diagnóstico:**
```bash
# Ver status dos containers
podman-compose ps

# Ver logs de um container específico
podman-compose logs [nome-do-serviço]

# Ver todos os logs com erros
podman-compose logs | grep -i error
```

**Soluções:**

1. **Falta de memória:**
```bash
# Verificar memória disponível
free -h

# Se necessário, aumentar swap
sudo fallocate -l 4G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile
```

2. **Falta de espaço em disco:**
```bash
# Verificar espaço
df -h

# Limpar imagens não utilizadas
podman system prune -a

# Limpar volumes não utilizados (CUIDADO!)
podman volume prune
```

3. **Portas já em uso:**
```bash
# Verificar portas em uso
sudo netstat -tulpn | grep LISTEN

# Ou com ss
sudo ss -tulpn | grep LISTEN

# Matar processo em porta específica
sudo fuser -k 8080/tcp
```

4. **Reiniciar do zero:**
```bash
make clean
make start
```

### ❌ Serviços lentos ou travando

**Causa:** Recursos insuficientes

**Solução:**
```bash
# Ver uso de recursos
podman stats

# Ajustar recursos no docker-compose.yml
# Exemplo para Spark Worker:
environment:
  - SPARK_WORKER_MEMORY=4G  # Era 2G
  - SPARK_WORKER_CORES=4    # Era 2
```

---

## Bancos de Dados

### 🔵 SQL Server não inicia

**Sintomas:**
- Container reinicia continuamente
- Erro nos logs sobre `tempdb` ou permissões

**Diagnóstico:**
```bash
podman logs poc-sqlserver
```

**Soluções:**

1. **Problema de permissões:**
```bash
# Remover volume e recriar
podman volume rm poc-datalake_sqlserver-data
podman-compose up -d sqlserver
```

2. **Memória insuficiente:**
```bash
# SQL Server precisa de pelo menos 2GB
# Adicionar no docker-compose.yml:
deploy:
  resources:
    limits:
      memory: 4G
```

3. **Senha fraca:**
```bash
# Certifique-se que a senha tem:
# - Maiúsculas e minúsculas
# - Números
# - Caracteres especiais
# - Pelo menos 8 caracteres
```

### 🐘 PostgreSQL não aceita conexões

**Sintomas:**
- `psql: connection refused`
- Timeout ao conectar

**Diagnóstico:**
```bash
podman exec poc-postgres pg_isready -U postgres
podman logs poc-postgres
```

**Soluções:**

1. **Aguardar inicialização:**
```bash
# PostgreSQL pode levar 30s para estar pronto
# Verificar logs até ver: "database system is ready to accept connections"
podman logs -f poc-postgres
```

2. **Problemas com o volume:**
```bash
# Se corrupto, recriar
podman-compose down
podman volume rm poc-datalake_postgres-data
podman-compose up -d postgres
```

### 🍃 MongoDB não autentica

**Sintomas:**
- `Authentication failed`
- Não consegue conectar com usuário/senha

**Diagnóstico:**
```bash
podman logs poc-mongodb
```

**Soluções:**

1. **Usar credenciais corretas:**
```bash
# Conectar como admin
podman exec -it poc-mongodb mongosh -u admin -p mongo123

# Se falhar, verificar variáveis de ambiente
podman inspect poc-mongodb | grep MONGO
```

2. **Recriar com credenciais limpas:**
```bash
podman-compose down
podman volume rm poc-datalake_mongo-data
podman-compose up -d mongodb
```

---

## Kafka e Debezium

### 📡 Kafka não está recebendo mensagens

**Diagnóstico:**
```bash
# Listar tópicos
podman exec poc-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Verificar se há mensagens
podman exec poc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic nome-do-topico \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000
```

**Soluções:**

1. **Zookeeper não está pronto:**
```bash
# Verificar Zookeeper
echo stat | nc localhost 2181

# Reiniciar se necessário
make restart-zookeeper
sleep 10
make restart-kafka
```

2. **Problema com offsets:**
```bash
# Resetar consumer group
podman exec poc-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group seu-grupo \
  --reset-offsets \
  --to-earliest \
  --all-topics \
  --execute
```

### 🔄 Debezium connector com erro

**Sintomas:**
- Status `FAILED`
- Não captura mudanças dos bancos

**Diagnóstico:**
```bash
# Ver status do conector
curl http://localhost:8083/connectors/postgres-connector/status | python3 -m json.tool

# Ver logs do Debezium
podman logs poc-debezium | tail -100
```

**Soluções comuns:**

#### PostgreSQL Connector

1. **WAL level incorreto:**
```bash
# Verificar configuração
podman exec poc-postgres psql -U postgres -c "SHOW wal_level"

# Se não for "logical":
podman exec poc-postgres psql -U postgres -c "ALTER SYSTEM SET wal_level = logical"
podman-compose restart postgres
```

2. **Slot de replicação já existe:**
```bash
# Listar slots
podman exec poc-postgres psql -U postgres -c \
  "SELECT * FROM pg_replication_slots"

# Remover slot antigo
podman exec poc-postgres psql -U postgres -c \
  "SELECT pg_drop_replication_slot('debezium_slot')"

# Recriar conector
curl -X DELETE http://localhost:8083/connectors/postgres-connector
./setup-debezium-connectors.sh
```

#### SQL Server Connector

1. **CDC não habilitado:**
```bash
# Verificar se CDC está ativo
podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd \
  -S localhost -U sa -P 'SqlServer2024!' -d vendas -Q \
  "SELECT is_cdc_enabled FROM sys.databases WHERE name = 'vendas'"

# Se retornar 0, habilitar:
podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd \
  -S localhost -U sa -P 'SqlServer2024!' -d vendas -Q \
  "EXEC sys.sp_cdc_enable_db"
```

2. **Tabela não tem CDC:**
```bash
# Verificar tabelas com CDC
podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd \
  -S localhost -U sa -P 'SqlServer2024!' -d vendas -Q \
  "SELECT name FROM sys.tables WHERE is_tracked_by_cdc = 1"

# Habilitar CDC na tabela
podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd \
  -S localhost -U sa -P 'SqlServer2024!' -d vendas -Q \
  "EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'produtos', @role_name = NULL"
```

#### MongoDB Connector

1. **Replica Set não configurado:**
```bash
# MongoDB precisa de replica set para CDC
podman exec poc-mongodb mongosh << EOF
rs.initiate({
  _id: "rs0",
  members: [{ _id: 0, host: "mongodb:27017" }]
})
EOF

# Aguardar 30s e recriar conector
sleep 30
curl -X DELETE http://localhost:8083/connectors/mongodb-connector
./setup-debezium-connectors.sh
```

---

## Spark

### ⚡ Jobs Spark falhando

**Diagnóstico:**
```bash
# Ver logs do Master
podman logs poc-spark-master

# Ver logs do Worker
podman logs poc-spark-worker

# Acessar UI
open http://localhost:8080
```

**Soluções:**

1. **Worker não conectado ao Master:**
```bash
# Verificar na UI se worker aparece
# Se não, reiniciar
make restart-spark-worker

# Verificar logs de conexão
podman logs poc-spark-worker | grep -i master
```

2. **Memória insuficiente:**
```bash
# Ajustar no docker-compose.yml
environment:
  - SPARK_WORKER_MEMORY=4G
  - SPARK_EXECUTOR_MEMORY=2G
```

3. **Problema com S3/MinIO:**
```bash
# Verificar conectividade
podman exec poc-spark-master curl -v http://minio:9000

# Adicionar jars necessários no spark-submit:
--packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262
```

---

## MinIO

### 🪣 Buckets não criados

**Diagnóstico:**
```bash
# Verificar se MinIO está rodando
curl http://localhost:9000/minio/health/live

# Verificar logs de inicialização
podman logs poc-minio-init
```

**Solução:**
```bash
# Executar manualmente
podman run --rm --network poc-datalake_datalake-network minio/mc \
  /bin/sh -c "
  mc alias set myminio http://minio:9000 minioadmin minioadmin123;
  mc mb myminio/bronze --ignore-existing;
  mc mb myminio/silver --ignore-existing;
  mc mb myminio/gold --ignore-existing;
  "
```

### 🔐 Erro de acesso negado

**Solução:**
```bash
# Ajustar políticas dos buckets
podman run --rm --network poc-datalake_datalake-network minio/mc \
  /bin/sh -c "
  mc alias set myminio http://minio:9000 minioadmin minioadmin123;
  mc anonymous set download myminio/bronze;
  mc anonymous set download myminio/silver;
  mc anonymous set download myminio/gold;
  "
```

---

## Trino

### 🔍 Trino não conecta aos catálogos

**Diagnóstico:**
```bash
# Ver logs do Trino
podman logs poc-trino

# Verificar configuração
podman exec poc-trino ls -la /etc/trino/catalog/
```

**Soluções:**

1. **Configurações ausentes:**
```bash
# Recriar configurações
./setup-trino-config.sh

# Reiniciar Trino
make restart-trino
```

2. **Bancos não estão acessíveis:**
```bash
# Testar conectividade
podman exec poc-trino curl -v http://postgres:5432
podman exec poc-trino curl -v http://sqlserver:1433
podman exec poc-trino curl -v http://mongodb:27017
```

### 🐌 Queries muito lentas

**Soluções:**

1. **Aumentar recursos:**
```yaml
# docker-compose.yml - adicionar em trino
deploy:
  resources:
    limits:
      memory: 4G
      cpus: '2'
```

2. **Usar filtros e limites:**
```sql
-- Sempre use WHERE e LIMIT em queries exploratórias
SELECT * FROM catalog.schema.table 
WHERE data >= DATE '2024-01-01'
LIMIT 1000;
```

---

## CKAN

### 📚 CKAN não carrega

**Diagnóstico:**
```bash
podman logs poc-ckan
podman logs poc-ckan-postgres
podman logs poc-ckan-redis
```

**Soluções:**

1. **Banco não inicializou:**
```bash
# Aguardar mais tempo
podman logs -f poc-ckan | grep -i ready

# Se travar, reiniciar
make restart-ckan-postgres
sleep 15
make restart-ckan
```

2. **Problema com volumes:**
```bash
# Recriar do zero
podman-compose down
podman volume rm poc-datalake_ckan-postgres-data
podman volume rm poc-datalake_ckan-storage
podman-compose up -d ckan-postgres
sleep 30
podman-compose up -d ckan
```

---

## Airflow

### 🌀 Airflow UI não carrega

**Diagnóstico:**
```bash
podman logs poc-airflow-webserver
curl http://localhost:8084/health
```

**Soluções:**

1. **Init não completou:**
```bash
# Verificar se init finalizou
podman logs poc-airflow-init

# Se necessário, executar novamente
podman-compose up -d airflow-init
sleep 30
make restart-airflow-webserver
```

2. **Banco não está pronto:**
```bash
# Verificar PostgreSQL do Airflow
podman exec poc-airflow-postgres pg_isready -U airflow

# Reiniciar sequência
make restart-airflow-postgres
sleep 15
podman-compose up -d airflow-init
sleep 20
make restart-airflow-webserver
```

### ⚠️ DAGs não aparecem

**Soluções:**

1. **Pasta de DAGs não montada:**
```bash
# Verificar se existe
ls -la ./dags/

# Se não, criar
mkdir -p dags

# Copiar DAG de exemplo
cp exemplo_pipeline_completo.py dags/

# Reiniciar scheduler
make restart-airflow-scheduler
```

2. **Erro de sintaxe no DAG:**
```bash
# Testar DAG manualmente
podman exec poc-airflow-webserver python /opt/airflow/dags/seu_dag.py
```

---

## Rede e Conectividade

### 🌐 Containers não se comunicam

**Diagnóstico:**
```bash
# Verificar rede
podman network ls
podman network inspect poc-datalake_datalake-network

# Testar DNS interno
podman exec poc-kafka ping -c 2 postgres
```

**Soluções:**

1. **Recriar rede:**
```bash
podman-compose down
podman network rm poc-datalake_datalake-network
podman-compose up -d
```

2. **Verificar firewall:**
```bash
# Desabilitar temporariamente para testar
sudo systemctl stop firewalld

# Se funcionar, adicionar regras:
sudo firewall-cmd --zone=trusted --add-interface=podman0 --permanent
sudo firewall-cmd --reload
```

---

## Performance

### 🐢 Sistema muito lento

**Diagnóstico:**
```bash
# Ver uso de recursos
podman stats

# Ver processos que mais consomem
top

# Ver I/O de disco
iostat -x 2
```

**Otimizações:**

1. **Reduzir número de workers:**
```yaml
# docker-compose.yml
# Comentar ou reduzir replicas:
# spark-worker: cores: 1, memory: 1G
# airflow-worker: remover ou usar LocalExecutor
```

2. **Usar volumes em disco mais rápido:**
```bash
# Se possível, usar SSD para volumes
# Mover para partição mais rápida:
podman volume inspect poc-datalake_sqlserver-data
```

3. **Limitar logs:**
```yaml
# docker-compose.yml - adicionar em cada serviço:
logging:
  driver: json-file
  options:
    max-size: "10m"
    max-file: "3"
```

---

## 🆘 Comandos Úteis para Debugging

```bash
# Ver TODOS os logs com timestamps
podman-compose logs -t -f

# Ver logs desde um horário
podman-compose logs --since 2024-01-01T10:00:00

# Salvar logs em arquivo
podman-compose logs > debug.log 2>&1

# Entrar em um container
podman exec -it poc-kafka /bin/bash

# Verificar variáveis de ambiente
podman exec poc-kafka env

# Verificar processos em um container
podman exec poc-kafka ps aux

# Copiar arquivo de/para container
podman cp poc-kafka:/tmp/arquivo.log ./
podman cp ./config.txt poc-kafka:/tmp/

# Ver uso de disco dos volumes
podman system df -v

# Ver eventos do podman
podman events --filter type=container

# Reiniciar TUDO de forma limpa
make clean
make setup
make start
make populate
make setup-debezium
```

---

## 📞 Quando pedir ajuda

Se nada funcionar, colete estas informações:

```bash
# Informações do sistema
uname -a
podman --version
podman-compose --version

# Status de todos os containers
podman-compose ps > status.txt

# Logs de todos os serviços
podman-compose logs > all-logs.txt 2>&1

# Informações de recursos
free -h > resources.txt
df -h >> resources.txt
podman stats --no-stream >> resources.txt
```

Depois abra uma issue com estes arquivos anexados!
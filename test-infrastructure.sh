#!/bin/bash

# Script para testar todos os componentes da infraestrutura

set -e

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

PASSED=0
FAILED=0

print_header() {
    echo ""
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
}

test_service() {
    local service_name=$1
    local test_command=$2
    local description=$3
    
    echo -n "Testing $service_name... "
    
    if eval "$test_command" &> /dev/null; then
        echo -e "${GREEN}✓ PASS${NC} - $description"
        ((PASSED++))
        return 0
    else
        echo -e "${RED}✗ FAIL${NC} - $description"
        ((FAILED++))
        return 1
    fi
}

print_header "🧪 TESTANDO INFRAESTRUTURA POC"

# ============================================
# TESTAR BANCOS DE DADOS
# ============================================

print_header "🗄️  BANCOS DE DADOS TRANSACIONAIS"

# SQL Server
test_service "SQL Server" \
    "podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'SqlServer2024!' -Q 'SELECT 1' -h -1" \
    "Conexão e query básica"

# PostgreSQL
test_service "PostgreSQL" \
    "podman exec poc-postgres psql -U postgres -c 'SELECT 1' -t" \
    "Conexão e query básica"

# MongoDB
test_service "MongoDB" \
    "podman exec poc-mongodb mongosh --quiet --eval 'db.version()'" \
    "Conexão e versão"

# ============================================
# TESTAR KAFKA E CDC
# ============================================

print_header "🔄 KAFKA E DEBEZIUM"

# Zookeeper
test_service "Zookeeper" \
    "echo stat | nc localhost 2181 | grep -q Mode" \
    "Zookeeper respondendo"

# Kafka
test_service "Kafka" \
    "podman exec poc-kafka kafka-broker-api-versions --bootstrap-server localhost:9092 2>&1 | grep -q 'ApiVersion'" \
    "Kafka broker ativo"

# Debezium
test_service "Debezium Connect" \
    "curl -s http://localhost:8083/ | grep -q version" \
    "API REST respondendo"

test_service "Debezium Plugins" \
    "curl -s http://localhost:8083/connector-plugins | grep -q 'debezium'" \
    "Plugins carregados"

# ============================================
# TESTAR SPARK
# ============================================

print_header "⚙️  APACHE SPARK"

test_service "Spark Master" \
    "curl -s http://localhost:8080 | grep -q 'Spark Master'" \
    "Interface web ativa"

test_service "Spark Worker" \
    "curl -s http://localhost:8081 | grep -q 'Spark Worker'" \
    "Worker conectado"

# ============================================
# TESTAR MINIO
# ============================================

print_header "🪣 MINIO (DATA LAKE)"

test_service "MinIO API" \
    "curl -s http://localhost:9000/minio/health/live | grep -q 'ok\|200'" \
    "API de saúde respondendo"

test_service "MinIO Console" \
    "curl -s http://localhost:9001 | grep -q 'MinIO Console'" \
    "Console web acessível"

# Verificar buckets
if command -v mc &> /dev/null; then
    test_service "MinIO Buckets" \
        "mc alias set testminio http://localhost:9000 minioadmin minioadmin123 && mc ls testminio | grep -q bronze" \
        "Buckets bronze/silver/gold criados"
else
    echo -e "${YELLOW}⚠ SKIP${NC} - mc (MinIO Client) não instalado"
fi

# ============================================
# TESTAR TRINO
# ============================================

print_header "🔍 TRINO (CONSULTA FEDERADA)"

test_service "Trino Server" \
    "curl -s http://localhost:8082/v1/info | grep -q 'starting\|running'" \
    "Servidor respondendo"

test_service "Trino Catalogs" \
    "curl -s http://localhost:8082/v1/info | grep -q 'coordinator'" \
    "Coordinator ativo"

# ============================================
# TESTAR CKAN
# ============================================

print_header "📚 CKAN (CATÁLOGO DE DADOS)"

test_service "CKAN PostgreSQL" \
    "podman exec poc-ckan-postgres psql -U ckan -d ckan -c 'SELECT 1' -t" \
    "Banco de dados CKAN"

test_service "CKAN Redis" \
    "podman exec poc-ckan-redis redis-cli ping | grep -q PONG" \
    "Cache Redis"

test_service "CKAN Web" \
    "curl -s http://localhost:5000 | grep -q 'CKAN'" \
    "Interface web ativa"

test_service "CKAN API" \
    "curl -s http://localhost:5000/api/3/action/status_show | grep -q 'success'" \
    "API respondendo"

# ============================================
# TESTAR AIRFLOW
# ============================================

print_header "🌀 AIRFLOW (ORQUESTRAÇÃO)"

test_service "Airflow PostgreSQL" \
    "podman exec poc-airflow-postgres psql -U airflow -d airflow -c 'SELECT 1' -t" \
    "Banco de dados Airflow"

test_service "Airflow Redis" \
    "podman exec poc-airflow-redis redis-cli ping | grep -q PONG" \
    "Broker Redis"

test_service "Airflow Webserver" \
    "curl -s http://localhost:8084/health | grep -q 'healthy\|200'" \
    "Webserver ativo"

test_service "Airflow Scheduler" \
    "podman ps | grep poc-airflow-scheduler | grep -q Up" \
    "Scheduler rodando"

test_service "Airflow Worker" \
    "podman ps | grep poc-airflow-worker | grep -q Up" \
    "Celery Worker ativo"

# ============================================
# TESTES DE INTEGRAÇÃO
# ============================================

print_header "🔗 TESTES DE INTEGRAÇÃO"

# Teste de conectividade entre serviços
test_service "Network Connectivity" \
    "podman network inspect poc-datalake_datalake-network | grep -q 'poc-'" \
    "Rede compartilhada entre containers"

# Teste de volumes
test_service "Data Volumes" \
    "podman volume ls | grep -q 'poc-datalake'" \
    "Volumes persistentes criados"

# ============================================
# RESUMO FINAL
# ============================================

print_header "📊 RESUMO DOS TESTES"

TOTAL=$((PASSED + FAILED))
SUCCESS_RATE=$(( PASSED * 100 / TOTAL ))

echo ""
echo -e "Total de testes: ${BLUE}$TOTAL${NC}"
echo -e "Aprovados:       ${GREEN}$PASSED${NC}"
echo -e "Falhados:        ${RED}$FAILED${NC}"
echo -e "Taxa de Sucesso: ${BLUE}${SUCCESS_RATE}%${NC}"
echo ""

if [ $FAILED -eq 0 ]; then
    echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${GREEN}✅ TODOS OS TESTES PASSARAM!${NC}"
    echo -e "${GREEN}🎉 Infraestrutura está funcionando corretamente!${NC}"
    echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    exit 0
else
    echo -e "${RED}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${RED}❌ ALGUNS TESTES FALHARAM!${NC}"
    echo -e "${YELLOW}💡 Dicas:${NC}"
    echo "   1. Verifique os logs: podman-compose logs [serviço]"
    echo "   2. Verifique status: podman-compose ps"
    echo "   3. Aguarde mais tempo e execute novamente"
    echo "   4. Reinicie serviços problemáticos"
    echo -e "${RED}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    exit 1
fi
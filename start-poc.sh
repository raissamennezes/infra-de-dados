#!/bin/bash

set -e

echo "🚀 Iniciando infraestrutura PoC Data Lakehouse..."
echo ""

# Cores para output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Verificar se docker está instalado
if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker não está instalado. Instale com:${NC}"
    echo "   curl -fsSL https://get.docker.com -o get-docker.sh"
    echo "   sudo sh get-docker.sh"
    echo "   ou siga: https://docs.docker.com/engine/install/"
    exit 1
fi

# Verificar se docker compose está disponível
if ! docker compose version &> /dev/null; then
    echo -e "${RED}❌ Docker Compose não está instalado ou ativo.${NC}"
    echo "   Instale o plugin: https://docs.docker.com/compose/install/"
    exit 1
fi

# Criar diretórios necessários
echo -e "${GREEN}📁 Criando estrutura de diretórios...${NC}"
mkdir -p dags
mkdir -p config/trino/catalog

# Criar configurações do Trino
echo -e "${GREEN}⚙️  Configurando Trino...${NC}"
bash setup-trino-config.sh

# Iniciar serviços em grupos (para evitar sobrecarga)
echo ""
echo -e "${GREEN}🔥 Fase 1: Iniciando bancos de dados...${NC}"
docker compose up -d sqlserver postgres mongodb

echo -e "${YELLOW}⏳ Aguardando bancos de dados ficarem saudáveis (30s)...${NC}"
sleep 30

echo ""
echo -e "${GREEN}🔥 Fase 2: Iniciando Kafka e Zookeeper...${NC}"
docker compose up -d zookeeper kafka

echo -e "${YELLOW}⏳ Aguardando Kafka ficar pronto (30s)...${NC}"
sleep 30

echo ""
echo -e "${GREEN}🔥 Fase 3: Iniciando Debezium Connect...${NC}"
docker compose up -d debezium-connect

echo -e "${YELLOW}⏳ Aguardando Debezium (20s)...${NC}"
sleep 20

echo ""
echo -e "${GREEN}🔥 Fase 4: Iniciando MinIO (Data Lake)...${NC}"
docker compose up -d minio
sleep 10
docker compose up -d minio-init

echo -e "${YELLOW}⏳ Aguardando MinIO (20s)...${NC}"
sleep 20

echo ""
echo -e "${GREEN}🔥 Fase 5: Iniciando Spark...${NC}"
docker compose up -d spark-master spark-worker

echo -e "${YELLOW}⏳ Aguardando Spark (15s)...${NC}"
sleep 15

echo ""
echo -e "${GREEN}🔥 Fase 6: Iniciando Trino...${NC}"
docker compose up -d trino

echo -e "${YELLOW}⏳ Aguardando Trino (30s)...${NC}"
sleep 30

echo ""
echo -e "${GREEN}🔥 Fase 7: Iniciando CKAN...${NC}"
docker compose up -d ckan-postgres ckan-redis
sleep 15
docker compose up -d ckan

echo -e "${YELLOW}⏳ Aguardando CKAN (30s)...${NC}"
sleep 30

echo ""
echo -e "${GREEN}🔥 Fase 8: Iniciando Airflow...${NC}"
docker compose up -d airflow-postgres airflow-redis
sleep 15
docker compose up -d airflow-init
sleep 20
docker compose up -d airflow-webserver airflow-scheduler airflow-worker

echo ""
echo -e "${GREEN}✅ Infraestrutura iniciada!${NC}"
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo -e "${GREEN}📊 SERVIÇOS DISPONÍVEIS:${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "🗄️  BANCOS DE DADOS:"
echo "   SQL Server:    localhost:1433  (sa / SqlServer2024!)"
echo "   PostgreSQL:    localhost:5432  (postgres / postgres123)"
echo "   MongoDB:       localhost:27017 (admin / mongo123)"
echo ""
echo "🔄 CDC & STREAMING:"
echo "   Kafka:         localhost:29092"
echo "   Debezium:      http://localhost:8083"
echo ""
echo "⚙️  PROCESSAMENTO:"
echo "   Spark Master:  http://localhost:8080"
echo "   Spark Worker:  http://localhost:8081"
echo ""
echo "🪣 DATA LAKE:"
echo "   MinIO Console: http://localhost:9001 (minioadmin / minioadmin123)"
echo "   MinIO API:     http://localhost:9000"
echo "   Buckets:       bronze, silver, gold"
echo ""
echo "🔍 CONSULTA:"
echo "   Trino:         http://localhost:8082"
echo ""
echo "📚 CATÁLOGO:"
echo "   CKAN:          http://localhost:5000 (admin / admin123)"
echo ""
echo "🌀 ORQUESTRAÇÃO:"
echo "   Airflow:       http://localhost:8084 (admin / admin123)"
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo -e "${YELLOW}💡 Dicas:${NC}"
echo "   • Use 'docker compose ps' para ver status dos containers"
echo "   • Use 'docker compose logs -f [serviço]' para ver logs"
echo "   • Use 'docker compose down' para parar tudo"
echo "   • Use './stop-poc.sh' para parar de forma organizada"
echo ""
echo -e "${GREEN}🎉 PoC pronta para uso!${NC}"
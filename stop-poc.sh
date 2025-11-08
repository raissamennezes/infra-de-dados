#!/bin/bash

set -e

echo "🛑 Parando infraestrutura PoC..."
echo ""

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

# Parar em ordem reversa para evitar problemas de dependência

echo -e "${YELLOW}Parando Airflow...${NC}"
docker compose stop airflow-worker airflow-scheduler airflow-webserver

echo -e "${YELLOW}Parando CKAN...${NC}"
docker compose stop ckan

echo -e "${YELLOW}Parando Trino...${NC}"
docker compose stop trino

echo -e "${YELLOW}Parando Spark...${NC}"
docker compose stop spark-worker spark-master

echo -e "${YELLOW}Parando MinIO...${NC}"
docker compose stop minio-init minio

echo -e "${YELLOW}Parando Debezium...${NC}"
docker compose stop debezium-connect

echo -e "${YELLOW}Parando Kafka...${NC}"
docker compose stop kafka zookeeper

echo -e "${YELLOW}Parando bancos de dados...${NC}"
docker compose stop mongodb postgres sqlserver

echo -e "${YELLOW}Parando serviços auxiliares...${NC}"
docker compose stop ckan-redis ckan-postgres airflow-redis airflow-postgres

echo ""
echo -e "${GREEN}✅ Todos os serviços foram parados!${NC}"
echo ""
echo "💡 Para remover completamente os containers:"
echo "   docker compose down"
echo ""
echo "💡 Para remover também os volumes (APAGA TODOS OS DADOS):"
echo "   docker compose down -v"
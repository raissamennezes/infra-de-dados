#!/bin/bash

# Script para configurar conectores Debezium automaticamente

set -e

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

DEBEZIUM_URL="http://localhost:8083"

print_step() {
    echo ""
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
}

wait_for_debezium() {
    echo -n "Aguardando Debezium Connect ficar pronto..."
    
    for i in {1..30}; do
        if curl -s "$DEBEZIUM_URL" > /dev/null 2>&1; then
            echo -e " ${GREEN}✓${NC}"
            return 0
        fi
        echo -n "."
        sleep 2
    done
    
    echo -e " ${RED}✗${NC}"
    echo -e "${RED}Debezium não está respondendo. Verifique os logs:${NC}"
    echo "podman-compose logs debezium-connect"
    exit 1
}

create_connector() {
    local connector_name=$1
    local connector_config=$2
    
    echo -n "Criando conector $connector_name... "
    
    # Remover conector se já existir
    curl -s -X DELETE "$DEBEZIUM_URL/connectors/$connector_name" > /dev/null 2>&1 || true
    
    # Criar novo conector
    response=$(curl -s -w "\n%{http_code}" -X POST "$DEBEZIUM_URL/connectors" \
        -H "Content-Type: application/json" \
        -d "$connector_config")
    
    http_code=$(echo "$response" | tail -n1)
    body=$(echo "$response" | head -n-1)
    
    if [ "$http_code" -eq 201 ] || [ "$http_code" -eq 200 ]; then
        echo -e "${GREEN}✓ Criado${NC}"
        return 0
    else
        echo -e "${RED}✗ Falhou (HTTP $http_code)${NC}"
        echo "Resposta: $body"
        return 1
    fi
}

check_connector_status() {
    local connector_name=$1
    
    echo -n "Verificando status de $connector_name... "
    
    status=$(curl -s "$DEBEZIUM_URL/connectors/$connector_name/status" | \
        python3 -c "import sys, json; print(json.load(sys.stdin)['connector']['state'])" 2>/dev/null || echo "UNKNOWN")
    
    if [ "$status" == "RUNNING" ]; then
        echo -e "${GREEN}✓ RUNNING${NC}"
        return 0
    else
        echo -e "${YELLOW}⚠ $status${NC}"
        return 1
    fi
}

print_step "🔄 CONFIGURANDO CONECTORES DEBEZIUM"

wait_for_debezium

# ============================================
# CONECTOR POSTGRESQL
# ============================================

print_step "🐘 Configurando PostgreSQL Connector"

# Primeiro, configurar PostgreSQL para replicação
echo "Configurando PostgreSQL para logical replication..."

podman exec poc-postgres psql -U postgres << 'EOF'
-- Verificar/configurar wal_level
ALTER SYSTEM SET wal_level = logical;
SELECT pg_reload_conf();
EOF

echo -e "${GREEN}✓ PostgreSQL configurado${NC}"

POSTGRES_CONNECTOR='{
  "name": "postgres-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "postgres",
    "database.password": "postgres123",
    "database.dbname": "transacional",
    "database.server.name": "postgres-server",
    "table.include.list": "public.clientes,public.vendas",
    "plugin.name": "pgoutput",
    "publication.autocreate.mode": "filtered",
    "slot.name": "debezium_slot",
    "heartbeat.interval.ms": "10000",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false"
  }
}'

create_connector "postgres-connector" "$POSTGRES_CONNECTOR"
sleep 5
check_connector_status "postgres-connector"

# ============================================
# CONECTOR SQL SERVER
# ============================================

print_step "🔵 Configurando SQL Server Connector"

# Verificar se CDC está habilitado
echo "Verificando CDC no SQL Server..."

podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'SqlServer2024!' -d vendas -Q "SELECT is_cdc_enabled FROM sys.databases WHERE name = 'vendas'" -h -1

SQLSERVER_CONNECTOR='{
  "name": "sqlserver-connector",
  "config": {
    "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
    "database.hostname": "sqlserver",
    "database.port": "1433",
    "database.user": "sa",
    "database.password": "SqlServer2024!",
    "database.names": "vendas",
    "database.server.name": "sqlserver-server",
    "table.include.list": "dbo.produtos",
    "database.encrypt": "false",
    "database.trustServerCertificate": "true",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false"
  }
}'

create_connector "sqlserver-connector" "$SQLSERVER_CONNECTOR"
sleep 5
check_connector_status "sqlserver-connector"

# ============================================
# CONECTOR MONGODB
# ============================================

print_step "🍃 Configurando MongoDB Connector"

MONGODB_CONNECTOR='{
  "name": "mongodb-connector",
  "config": {
    "connector.class": "io.debezium.connector.mongodb.MongoDbConnector",
    "mongodb.connection.string": "mongodb://admin:mongo123@mongodb:27017/?replicaSet=rs0",
    "mongodb.name": "mongodb-server",
    "collection.include.list": "testdb.usuarios,testdb.pedidos",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.connector.mongodb.transforms.ExtractNewDocumentState",
    "transforms.unwrap.drop.tombstones": "false",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false"
  }
}'

# MongoDB precisa de replica set, vamos configurar
echo "Configurando MongoDB Replica Set..."

podman exec poc-mongodb mongosh --quiet << 'EOF' || true
rs.initiate({
  _id: "rs0",
  members: [
    { _id: 0, host: "mongodb:27017" }
  ]
});
EOF

sleep 10

create_connector "mongodb-connector" "$MONGODB_CONNECTOR" || \
    echo -e "${YELLOW}⚠ MongoDB connector pode falhar sem replica set configurado${NC}"

sleep 5
check_connector_status "mongodb-connector" || true

# ============================================
# LISTAR TODOS OS CONECTORES
# ============================================

print_step "📊 RESUMO DOS CONECTORES"

echo ""
echo "Conectores ativos:"
curl -s "$DEBEZIUM_URL/connectors" | python3 -m json.tool

echo ""
echo "Status detalhado:"
for connector in postgres-connector sqlserver-connector mongodb-connector; do
    echo ""
    echo "═══════════════════════════════════════════════════════"
    echo "Conector: $connector"
    echo "═══════════════════════════════════════════════════════"
    
    status=$(curl -s "$DEBEZIUM_URL/connectors/$connector/status" 2>/dev/null)
    
    if [ -n "$status" ]; then
        echo "$status" | python3 -m json.tool
    else
        echo -e "${RED}Conector não encontrado${NC}"
    fi
done

# ============================================
# VERIFICAR TÓPICOS KAFKA
# ============================================

print_step "📡 VERIFICANDO TÓPICOS KAFKA"

echo ""
echo "Aguardando tópicos serem criados (10s)..."
sleep 10

echo ""
echo "Tópicos criados pelo Debezium:"
podman exec poc-kafka kafka-topics --bootstrap-server localhost:9092 --list | grep -E "(postgres|sqlserver|mongodb)" || \
    echo -e "${YELLOW}Nenhum tópico encontrado ainda. Aguarde alguns segundos e verifique novamente.${NC}"

# ============================================
# INSTRUÇÕES FINAIS
# ============================================

print_step "✅ CONFIGURAÇÃO CONCLUÍDA"

echo ""
echo -e "${GREEN}✓ Conectores Debezium configurados!${NC}"
echo ""
echo -e "${YELLOW}💡 Para verificar as mensagens no Kafka:${NC}"
echo ""
echo "# PostgreSQL - Clientes"
echo "podman exec poc-kafka kafka-console-consumer \\"
echo "  --bootstrap-server localhost:9092 \\"
echo "  --topic postgres-server.public.clientes \\"
echo "  --from-beginning --max-messages 5"
echo ""
echo "# PostgreSQL - Vendas"
echo "podman exec poc-kafka kafka-console-consumer \\"
echo "  --bootstrap-server localhost:9092 \\"
echo "  --topic postgres-server.public.vendas \\"
echo "  --from-beginning --max-messages 5"
echo ""
echo "# SQL Server - Produtos"
echo "podman exec poc-kafka kafka-console-consumer \\"
echo "  --bootstrap-server localhost:9092 \\"
echo "  --topic sqlserver-server.dbo.produtos \\"
echo "  --from-beginning --max-messages 5"
echo ""
echo -e "${YELLOW}💡 Para gerar mudanças e testar CDC:${NC}"
echo ""
echo "# Inserir novo cliente no PostgreSQL"
echo "podman exec poc-postgres psql -U postgres -d transacional -c \\"
echo "  \"INSERT INTO clientes (nome, email, cidade, estado) \\"
echo "   VALUES ('Teste CDC', 'teste@email.com', 'São Paulo', 'SP')\""
echo ""
echo "# Atualizar produto no SQL Server"
echo "podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa \\"
echo "  -P 'SqlServer2024!' -d vendas -Q \\"
echo "  \"UPDATE produtos SET preco = 6499.99 WHERE id = 1\""
echo ""
echo -e "${YELLOW}💡 Comandos úteis:${NC}"
echo ""
echo "# Ver status dos conectores"
echo "curl http://localhost:8083/connectors/postgres-connector/status | python3 -m json.tool"
echo ""
echo "# Pausar um conector"
echo "curl -X PUT http://localhost:8083/connectors/postgres-connector/pause"
echo ""
echo "# Retomar um conector"
echo "curl -X PUT http://localhost:8083/connectors/postgres-connector/resume"
echo ""
echo "# Deletar um conector"
echo "curl -X DELETE http://localhost:8083/connectors/postgres-connector"
echo ""
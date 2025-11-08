#!/bin/bash

# Script de monitoramento contínuo da infraestrutura

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Função para limpar a tela
clear_screen() {
    clear
    echo -e "${BLUE}╔════════════════════════════════════════════════════════════════╗${NC}"
    echo -e "${BLUE}║          PoC Data Lakehouse - Monitor em Tempo Real           ║${NC}"
    echo -e "${BLUE}║                $(date '+%d/%m/%Y %H:%M:%S')                        ║${NC}"
    echo -e "${BLUE}╚════════════════════════════════════════════════════════════════╝${NC}"
    echo ""
}

# Função para verificar status de um serviço
check_service() {
    local name=$1
    local check_command=$2
    
    if eval "$check_command" &> /dev/null; then
        echo -e "  ${GREEN}●${NC} $name"
        return 0
    else
        echo -e "  ${RED}●${NC} $name"
        return 1
    fi
}

# Função para obter estatísticas de container
get_container_stats() {
    local container=$1
    podman stats --no-stream --format "{{.CPUPerc}},{{.MemUsage}}" "$container" 2>/dev/null
}

# Função principal de monitoramento
monitor() {
    while true; do
        clear_screen
        
        # ============================================
        # SERVIÇOS
        # ============================================
        echo -e "${BLUE}┌─ SERVIÇOS${NC}"
        
        echo -e "${YELLOW}Bancos de Dados:${NC}"
        check_service "SQL Server      " "podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'SqlServer2024!' -Q 'SELECT 1' -h -1"
        check_service "PostgreSQL      " "podman exec poc-postgres pg_isready -U postgres"
        check_service "MongoDB         " "podman exec poc-mongodb mongosh --quiet --eval 'db.version()'"
        
        echo ""
        echo -e "${YELLOW}CDC & Streaming:${NC}"
        check_service "Zookeeper       " "echo stat | nc localhost 2181"
        check_service "Kafka           " "podman exec poc-kafka kafka-broker-api-versions --bootstrap-server localhost:9092 2>&1 | grep -q ApiVersion"
        check_service "Debezium        " "curl -sf http://localhost:8083/"
        
        echo ""
        echo -e "${YELLOW}Processamento:${NC}"
        check_service "Spark Master    " "curl -sf http://localhost:8080"
        check_service "Spark Worker    " "curl -sf http://localhost:8081"
        
        echo ""
        echo -e "${YELLOW}Armazenamento:${NC}"
        check_service "MinIO           " "curl -sf http://localhost:9000/minio/health/live"
        
        echo ""
        echo -e "${YELLOW}Consulta & Catálogo:${NC}"
        check_service "Trino           " "curl -sf http://localhost:8082/v1/info"
        check_service "CKAN            " "curl -sf http://localhost:5000"
        
        echo ""
        echo -e "${YELLOW}Orquestração:${NC}"
        check_service "Airflow Web     " "curl -sf http://localhost:8084/health"
        check_service "Airflow Sched   " "podman ps | grep poc-airflow-scheduler | grep -q Up"
        check_service "Airflow Worker  " "podman ps | grep poc-airflow-worker | grep -q Up"
        
        echo ""
        
        # ============================================
        # USO DE RECURSOS
        # ============================================
        echo -e "${BLUE}┌─ USO DE RECURSOS${NC}"
        echo ""
        
        # Memória e CPU do sistema
        echo -e "${YELLOW}Sistema:${NC}"
        mem_total=$(free -h | awk '/^Mem:/ {print $2}')
        mem_used=$(free -h | awk '/^Mem:/ {print $3}')
        mem_percent=$(free | awk '/^Mem:/ {printf "%.1f", $3/$2 * 100}')
        echo -e "  Memória: ${mem_used}/${mem_total} (${mem_percent}%)"
        
        cpu_usage=$(top -bn1 | grep "Cpu(s)" | sed "s/.*, *\([0-9.]*\)%* id.*/\1/" | awk '{print 100 - $1}')
        echo -e "  CPU: ${cpu_usage}%"
        
        disk_usage=$(df -h / | awk 'NR==2 {print $5}')
        echo -e "  Disco: ${disk_usage}"
        
        echo ""
        echo -e "${YELLOW}Top 5 Containers (CPU):${NC}"
        podman stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" 2>/dev/null | head -n 6 | tail -n 5
        
        echo ""
        
        # ============================================
        # MÉTRICAS ESPECÍFICAS
        # ============================================
        echo -e "${BLUE}┌─ MÉTRICAS${NC}"
        echo ""
        
        # Kafka
        kafka_topics=$(podman exec poc-kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null | wc -l)
        echo -e "${YELLOW}Kafka:${NC}           $kafka_topics tópicos"
        
        # Debezium
        debezium_connectors=$(curl -s http://localhost:8083/connectors 2>/dev/null | python3 -c "import sys, json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo "0")
        echo -e "${YELLOW}Debezium:${NC}        $debezium_connectors conectores"
        
        # MinIO
        minio_buckets=$(podman run --rm --network poc-datalake_datalake-network minio/mc /bin/sh -c "mc alias set myminio http://minio:9000 minioadmin minioadmin123 2>/dev/null && mc ls myminio 2>/dev/null" | wc -l)
        echo -e "${YELLOW}MinIO:${NC}           $minio_buckets buckets"
        
        # PostgreSQL
        pg_connections=$(podman exec poc-postgres psql -U postgres -t -c "SELECT count(*) FROM pg_stat_activity WHERE datname='transacional'" 2>/dev/null | tr -d ' ')
        echo -e "${YELLOW}PostgreSQL:${NC}      $pg_connections conexões ativas"
        
        # Airflow
        airflow_dags=$(podman exec poc-airflow-webserver airflow dags list 2>/dev/null | wc -l)
        echo -e "${YELLOW}Airflow:${NC}         $airflow_dags DAGs"
        
        echo ""
        
        # ============================================
        # ALERTAS
        # ============================================
        echo -e "${BLUE}┌─ ALERTAS${NC}"
        echo ""
        
        alerts=0
        
        # Verificar memória alta
        if (( $(echo "$mem_percent > 90" | bc -l) )); then
            echo -e "  ${RED}⚠${NC} Memória acima de 90%"
            ((alerts++))
        fi
        
        # Verificar containers reiniciando
        restarting=$(podman ps -a --format "{{.Status}}" | grep -c "Restarting")
        if [ "$restarting" -gt 0 ]; then
            echo -e "  ${RED}⚠${NC} $restarting container(s) reiniciando"
            ((alerts++))
        fi
        
        # Verificar containers parados que deveriam estar rodando
        exited=$(podman ps -a --filter "name=poc-" --format "{{.Status}}" | grep -c "Exited")
        if [ "$exited" -gt 0 ]; then
            echo -e "  ${RED}⚠${NC} $exited container(s) parado(s)"
            ((alerts++))
        fi
        
        # Verificar espaço em disco
        disk_percent=$(df / | awk 'NR==2 {print $5}' | sed 's/%//')
        if [ "$disk_percent" -gt 85 ]; then
            echo -e "  ${RED}⚠${NC} Disco acima de 85%"
            ((alerts++))
        fi
        
        if [ "$alerts" -eq 0 ]; then
            echo -e "  ${GREEN}✓${NC} Nenhum alerta"
        fi
        
        echo ""
        
        # ============================================
        # RODAPÉ
        # ============================================
        echo -e "${BLUE}════════════════════════════════════════════════════════════════${NC}"
        echo -e "Pressione ${YELLOW}Ctrl+C${NC} para sair | Atualização a cada 5 segundos"
        
        sleep 5
    done
}

# Função para mostrar dashboard compacto
dashboard() {
    clear_screen
    
    echo -e "${BLUE}┌─ DASHBOARD RÁPIDO${NC}"
    echo ""
    
    # URLs de acesso
    echo -e "${YELLOW}URLs de Acesso:${NC}"
    echo "  Spark Master:    http://localhost:8080"
    echo "  Spark Worker:    http://localhost:8081"
    echo "  MinIO Console:   http://localhost:9001"
    echo "  Trino:           http://localhost:8082"
    echo "  CKAN:            http://localhost:5000"
    echo "  Airflow:         http://localhost:8084"
    echo "  Debezium:        http://localhost:8083"
    
    echo ""
    
    # Status resumido
    echo -e "${YELLOW}Status Geral:${NC}"
    total=$(podman ps -a --filter "name=poc-" --format "{{.Names}}" | wc -l)
    running=$(podman ps --filter "name=poc-" --format "{{.Names}}" | wc -l)
    echo "  Containers: $running/$total rodando"
    
    # Recursos
    echo ""
    echo -e "${YELLOW}Recursos:${NC}"
    echo "  Memória: $(free -h | awk '/^Mem:/ {print $3"/"$2}')"
    echo "  Disco: $(df -h / | awk 'NR==2 {print $3"/"$2" ("$5")"}')"
    
    echo ""
    echo -e "${BLUE}════════════════════════════════════════════════════════════════${NC}"
}

# Menu principal
case "${1:-monitor}" in
    monitor)
        echo "Iniciando monitoramento..."
        sleep 1
        monitor
        ;;
    dashboard)
        dashboard
        ;;
    once)
        clear_screen
        monitor | head -n 100
        ;;
    *)
        echo "Uso: $0 [monitor|dashboard|once]"
        echo ""
        echo "  monitor    - Monitoramento contínuo (padrão)"
        echo "  dashboard  - Dashboard estático com URLs"
        echo "  once       - Executar uma vez e sair"
        exit 1
        ;;
esac
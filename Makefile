.PHONY: help start stop restart clean test logs populate setup-debezium status ps

# Variáveis
COMPOSE = docker compose
SERVICES = sqlserver postgres mongodb zookeeper kafka debezium-connect minio spark-master spark-worker trino ckan airflow-webserver

# Cores para output
GREEN = \033[0;32m
YELLOW = \033[1;33m
BLUE = \033[0;34m
NC = \033[0m

help: ## Mostra esta mensagem de ajuda
	@echo ""
	@echo "$(BLUE)═══════════════════════════════════════════════════════$(NC)"
	@echo "$(BLUE)           PoC Data Lakehouse - Comandos Make          $(NC)"
	@echo "$(BLUE)═══════════════════════════════════════════════════════$(NC)"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "$(GREEN)%-20s$(NC) %s\n", $$1, $$2}'
	@echo ""

start: ## Inicia toda a infraestrutura
	@echo "$(BLUE)🚀 Iniciando infraestrutura...$(NC)"
	@./start-poc.sh

stop: ## Para todos os serviços
	@echo "$(YELLOW)🛑 Parando serviços...$(NC)"
	@./stop-poc.sh

restart: stop start ## Reinicia toda a infraestrutura

clean: ## Para e remove containers e volumes (APAGA DADOS!)
	@echo "$(YELLOW)⚠️  ATENÇÃO: Isso irá remover todos os dados!$(NC)"
	@read -p "Tem certeza? (y/N): " confirm && [ "$$confirm" = "y" ] || exit 1
	@echo "$(YELLOW)🗑️  Removendo containers e volumes...$(NC)"
	@$(COMPOSE) down -v
	@echo "$(GREEN)✓ Limpeza concluída$(NC)"

status: ## Mostra status de todos os serviços
	@echo "$(BLUE)📊 Status dos serviços:$(NC)"
	@echo ""
	@$(COMPOSE) ps

ps: status ## Alias para status

test: ## Executa testes de infraestrutura
	@echo "$(BLUE)🧪 Executando testes...$(NC)"
	@./test-infrastructure.sh

logs: ## Mostra logs de todos os serviços
	@$(COMPOSE) logs -f --tail=100

logs-%: ## Mostra logs de um serviço específico (ex: make logs-kafka)
	@$(COMPOSE) logs -f --tail=100 $*

populate: ## Popula bancos com dados de exemplo
	@echo "$(BLUE)📝 Populando dados de exemplo...$(NC)"
	@./populate-sample-data.sh

setup-debezium: ## Configura conectores Debezium
	@echo "$(BLUE)🔄 Configurando Debezium...$(NC)"
	@./setup-debezium-connectors.sh

setup-trino: ## Configura catálogos Trino
	@echo "$(BLUE)🔍 Configurando Trino...$(NC)"
	@./setup-trino-config.sh

setup: setup-trino ## Configura todos os componentes

init: start populate setup-debezium ## Inicialização completa (start + populate + debezium)
	@echo ""
	@echo "$(GREEN)═══════════════════════════════════════════════════════$(NC)"
	@echo "$(GREEN)✅ Inicialização completa concluída!$(NC)"
	@echo "$(GREEN)═══════════════════════════════════════════════════════$(NC)"

# Comandos para serviços específicos

kafka-topics: ## Lista tópicos Kafka
	@echo "$(BLUE)📡 Tópicos Kafka:$(NC)"
	@docker exec poc-kafka kafka-topics --bootstrap-server localhost:9092 --list

kafka-consume-%: ## Consome mensagens de um tópico (ex: make kafka-consume-postgres-server.public.vendas)
	@echo "$(BLUE)📨 Consumindo tópico $*...$(NC)"
	@docker exec poc-kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic $* \
		--from-beginning \
		--max-messages 10

debezium-connectors: ## Lista conectores Debezium
	@echo "$(BLUE)🔄 Conectores Debezium:$(NC)"
	@curl -s http://localhost:8083/connectors | python3 -m json.tool

debezium-status-%: ## Mostra status de um conector (ex: make debezium-status-postgres-connector)
	@echo "$(BLUE)🔍 Status do conector $*:$(NC)"
	@curl -s http://localhost:8083/connectors/$*/status | python3 -m json.tool

minio-buckets: ## Lista buckets MinIO
	@echo "$(BLUE)🪣 Buckets MinIO:$(NC)"
	@docker run --rm --network poc-datalake_datalake-network minio/mc \
		/bin/sh -c "mc alias set myminio http://minio:9000 minioadmin minioadmin123 && mc ls myminio"

spark-submit-%: ## Submete job Spark (ex: make spark-submit-example.py)
	@echo "$(BLUE)⚡ Submetendo job Spark: $*$(NC)"
	@docker exec poc-spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/bitnami/spark/jobs/$*

trino-cli: ## Abre CLI do Trino
	@echo "$(BLUE)🔍 Abrindo Trino CLI...$(NC)"
	@docker run --rm -it --network poc-datalake_datalake-network \
		trinodb/trino:435 trino --server http://trino:8080

psql: ## Conecta ao PostgreSQL
	@echo "$(BLUE)🐘 Conectando ao PostgreSQL...$(NC)"
	@docker exec -it poc-postgres psql -U postgres -d transacional

sqlcmd: ## Conecta ao SQL Server
	@echo "$(BLUE)🔵 Conectando ao SQL Server...$(NC)"
	@docker exec -it poc-sqlserver /opt/mssql-tools/bin/sqlcmd \
		-S localhost -U sa -P 'SqlServer2024!'

mongosh: ## Conecta ao MongoDB
	@echo "$(BLUE)🍃 Conectando ao MongoDB...$(NC}"
	@docker exec -it poc-mongodb mongosh

# Health checks

health: ## Verifica saúde de todos os serviços
	@echo "$(BLUE)🏥 Verificando saúde dos serviços...$(NC)"
	@echo ""
	@echo "SQL Server:"; curl -s http://localhost:1433 > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "PostgreSQL:"; docker exec poc-postgres pg_isready -U postgres > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "MongoDB:"; docker exec poc-mongodb mongosh --quiet --eval "db.adminCommand('ping')" > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "Kafka:"; curl -s http://localhost:29092 > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "Debezium:"; curl -s http://localhost:8083 > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "Spark:"; curl -s http://localhost:8080 > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "MinIO:"; curl -s http://localhost:9000/minio/health/live > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "Trino:"; curl -s http://localhost:8082/v1/info > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "CKAN:"; curl -s http://localhost:5000 > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"
	@echo "Airflow:"; curl -s http://localhost:8084/health > /dev/null 2>&1 && echo "$(GREEN)✓$(NC)" || echo "$(YELLOW)✗$(NC)"

# Troubleshooting

restart-%: ## Reinicia um serviço específico (ex: make restart-kafka)
	@echo "$(YELLOW)🔄 Reiniciando $*...$(NC)"
	@$(COMPOSE) restart $*

down-%: ## Para um serviço específico (ex: make down-kafka)
	@echo "$(YELLOW)⬇️  Parando $*...$(NC)"
	@$(COMPOSE) stop $*

up-%: ## Inicia um serviço específico (ex: make up-kafka)
	@echo "$(GREEN)⬆️  Iniciando $*...$(NC)"
	@$(COMPOSE) up -d $*

exec-%: ## Executa shell em um container (ex: make exec-kafka)
	@echo "$(BLUE)💻 Abrindo shell em $*...$(NC)"
	@podman exec -it poc-$* /bin/bash || podman exec -it poc-$* /bin/sh

inspect-%: ## Inspeciona um container (ex: make inspect-kafka)
	@echo "$(BLUE)🔍 Inspecionando $*...$(NC)"
	@podman inspect poc-$*

# Backup e restore

backup: ## Cria backup dos volumes
	@echo "$(BLUE)💾 Criando backup...$(NC)"
	@mkdir -p backups
	@podman volume ls | grep poc-datalake | awk '{print $$2}' | while read vol; do \
		echo "Backup de $$vol..."; \
		podman run --rm -v $$vol:/data -v $(PWD)/backups:/backup alpine \
			tar czf /backup/$$vol-$(shell date +%Y%m%d_%H%M%S).tar.gz -C /data .; \
	done
	@echo "$(GREEN)✓ Backup concluído em ./backups/$(NC)"

# Monitoring

stats: ## Mostra estatísticas de uso de recursos
	@echo "$(BLUE)📊 Estatísticas de recursos:$(NC)"
	@podman stats --no-stream

ports: ## Lista portas expostas
	@echo "$(BLUE)🔌 Portas expostas:$(NC)"
	@echo ""
	@echo "SQL Server:        1433"
	@echo "PostgreSQL:        5432"
	@echo "MongoDB:           27017"
	@echo "Kafka:             29092"
	@echo "Debezium:          8083"
	@echo "Spark Master UI:   8080"
	@echo "Spark Worker UI:   8081"
	@echo "MinIO Console:     9001"
	@echo "MinIO API:         9000"
	@echo "Trino:             8082"
	@echo "CKAN:              5000"
	@echo "Airflow:           8084"

urls: ## Mostra URLs de acesso
	@echo "$(BLUE)🌐 URLs de acesso:$(NC)"
	@echo ""
	@echo "Spark Master:      $(GREEN)http://localhost:8080$(NC)"
	@echo "Spark Worker:      $(GREEN)http://localhost:8081$(NC)"
	@echo "MinIO Console:     $(GREEN)http://localhost:9001$(NC) (minioadmin/minioadmin123)"
	@echo "Trino:             $(GREEN)http://localhost:8082$(NC)"
	@echo "CKAN:              $(GREEN)http://localhost:5000$(NC) (admin/admin123)"
	@echo "Airflow:           $(GREEN)http://localhost:8084$(NC) (admin/admin123)"
	@echo "Debezium API:      $(GREEN)http://localhost:8083$(NC)"

# Development helpers

watch-logs-%: ## Acompanha logs de um serviço (ex: make watch-logs-kafka)
	@$(COMPOSE) logs -f --tail=50 $*

tail-%: ## Mostra últimas 100 linhas de log (ex: make tail-kafka)
	@$(COMPOSE) logs --tail=100 $*
	
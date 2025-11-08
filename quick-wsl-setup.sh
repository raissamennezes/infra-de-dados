#!/bin/bash

# Script de setup rápido para WSL Ubuntu
# Execute com: bash quick-wsl-setup.sh

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
BLUE='\033[0;34m'
NC='\033[0m'

clear

echo -e "${BLUE}╔════════════════════════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║     Setup Rápido - PoC Data Lakehouse no WSL Ubuntu           ║${NC}"
echo -e "${BLUE}╚════════════════════════════════════════════════════════════════╝${NC}"
echo ""

# ============================================
# 1. VERIFICAR WSL
# ============================================

echo -e "${YELLOW}[1/8]${NC} Verificando WSL..."

if grep -qi microsoft /proc/version; then
    echo -e "${GREEN}✓${NC} Rodando no WSL"
else
    echo -e "${RED}✗${NC} Não está no WSL. Execute 'wsl' primeiro."
    exit 1
fi

# ============================================
# 2. VERIFICAR/INSTALAR DOCKER
# ============================================

echo ""
echo -e "${YELLOW}[2/8]${NC} Verificando Docker..."

if command -v docker &> /dev/null; then
    echo -e "${GREEN}✓${NC} Docker já instalado"
else
    echo -e "${YELLOW}!${NC} Docker não encontrado. Instalando..."
    
    # Atualizar pacotes
    sudo apt update
    
    # Instalar Docker
    curl -fsSL https://get.docker.com -o get-docker.sh
    sudo sh get-docker.sh
    rm get-docker.sh
    
    echo -e "${GREEN}✓${NC} Docker instalado"
fi

# Verificar Docker Compose
if docker compose version &> /dev/null; then
    echo -e "${GREEN}✓${NC} Docker Compose disponível"
else
    echo -e "${RED}✗${NC} Docker Compose não encontrado"
    exit 1
fi

# ============================================
# 3. CONFIGURAR PERMISSÕES
# ============================================

echo ""
echo -e "${YELLOW}[3/8]${NC} Configurando permissões..."

# Adicionar usuário ao grupo docker
sudo usermod -aG docker $USER

echo -e "${GREEN}✓${NC} Usuário adicionado ao grupo docker"

# ============================================
# 4. INICIAR DOCKER
# ============================================

echo ""
echo -e "${YELLOW}[4/8]${NC} Iniciando Docker..."

sudo service docker start

# Esperar Docker iniciar
sleep 3

if sudo service docker status | grep -q "running"; then
    echo -e "${GREEN}✓${NC} Docker rodando"
else
    echo -e "${RED}✗${NC} Falha ao iniciar Docker"
    exit 1
fi

# ============================================
# 5. VERIFICAR ARQUIVOS
# ============================================

echo ""
echo -e "${YELLOW}[5/8]${NC} Verificando arquivos..."

required_files=(
    "docker-compose.yml"
    "start-poc.sh"
    "setup-trino-config.sh"
)

missing_files=0

for file in "${required_files[@]}"; do
    if [ -f "$file" ]; then
        echo -e "${GREEN}✓${NC} $file"
    else
        echo -e "${RED}✗${NC} $file não encontrado"
        missing_files=$((missing_files + 1))
    fi
done

if [ $missing_files -gt 0 ]; then
    echo ""
    echo -e "${RED}Arquivos faltando! Certifique-se de estar no diretório correto.${NC}"
    exit 1
fi

# ============================================
# 6. DAR PERMISSÕES
# ============================================

echo ""
echo -e "${YELLOW}[6/8]${NC} Ajustando permissões dos scripts..."

chmod +x *.sh 2>/dev/null || true

echo -e "${GREEN}✓${NC} Permissões ajustadas"

# ============================================
# 7. VERIFICAR RECURSOS
# ============================================

echo ""
echo -e "${YELLOW}[7/8]${NC} Verificando recursos do sistema..."

# Memória
mem_total=$(free -g | awk '/^Mem:/ {print $2}')
echo -e "  Memória: ${mem_total}GB"

if [ $mem_total -lt 6 ]; then
    echo -e "${YELLOW}  ⚠ Recomendado: 8GB ou mais${NC}"
fi

# Espaço em disco
disk_free=$(df -h . | awk 'NR==2 {print $4}')
echo -e "  Espaço disponível: ${disk_free}"

# CPUs
cpus=$(nproc)
echo -e "  CPUs: ${cpus}"

# ============================================
# 8. CONFIGURAR TRINO
# ============================================

echo ""
echo -e "${YELLOW}[8/8]${NC} Configurando Trino..."

./setup-trino-config.sh

echo ""
echo -e "${GREEN}╔════════════════════════════════════════════════════════════════╗${NC}"
echo -e "${GREEN}║                    ✓ SETUP CONCLUÍDO!                         ║${NC}"
echo -e "${GREEN}╚════════════════════════════════════════════════════════════════╝${NC}"
echo ""
echo -e "${BLUE}Próximos passos:${NC}"
echo ""
echo -e "1. ${YELLOW}Aplicar permissões do Docker:${NC}"
echo "   ${BLUE}newgrp docker${NC}"
echo ""
echo -e "2. ${YELLOW}Iniciar infraestrutura:${NC}"
echo "   ${BLUE}make init${NC}"
echo "   ou"
echo "   ${BLUE}./start-poc.sh${NC}"
echo ""
echo -e "3. ${YELLOW}Monitorar progresso:${NC}"
echo "   ${BLUE}docker compose logs -f${NC}"
echo ""
echo -e "4. ${YELLOW}Acessar interfaces (após ~7min):${NC}"
echo "   • Airflow:  http://localhost:8084"
echo "   • MinIO:    http://localhost:9001"
echo "   • Spark:    http://localhost:8080"
echo "   • CKAN:     http://localhost:5000"
echo ""
echo -e "${YELLOW}💡 Dica:${NC} Use 'make help' para ver todos os comandos disponíveis"
echo ""
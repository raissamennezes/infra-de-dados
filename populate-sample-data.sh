#!/bin/bash

# Script para popular bancos de dados com dados de exemplo

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_step() {
    echo ""
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
}

print_step "📝 POPULANDO BANCOS DE DADOS COM DADOS DE EXEMPLO"

# ============================================
# SQL SERVER
# ============================================

print_step "🔵 Populando SQL Server"

echo "Criando banco de dados e tabelas..."

podman exec -i poc-sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'SqlServer2024!' << 'EOF'
-- Criar banco de dados
IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = 'vendas')
BEGIN
    CREATE DATABASE vendas;
END
GO

USE vendas;
GO

-- Criar tabela de produtos
IF OBJECT_ID('dbo.produtos', 'U') IS NOT NULL
    DROP TABLE dbo.produtos;
GO

CREATE TABLE dbo.produtos (
    id INT PRIMARY KEY IDENTITY(1,1),
    nome VARCHAR(100) NOT NULL,
    preco DECIMAL(10,2) NOT NULL,
    categoria VARCHAR(50),
    estoque INT DEFAULT 0,
    data_cadastro DATETIME DEFAULT GETDATE()
);
GO

-- Inserir produtos
INSERT INTO dbo.produtos (nome, preco, categoria, estoque) VALUES
('Notebook Dell XPS 13', 5999.99, 'Informática', 15),
('Mouse Logitech MX Master', 349.90, 'Periféricos', 50),
('Teclado Mecânico Keychron', 599.00, 'Periféricos', 30),
('Monitor LG 27"', 1299.00, 'Monitores', 20),
('Webcam Logitech C920', 459.90, 'Periféricos', 25),
('Headset HyperX Cloud', 399.00, 'Áudio', 40),
('SSD Samsung 1TB', 549.00, 'Armazenamento', 60),
('Cadeira Gamer DXRacer', 1899.00, 'Móveis', 10),
('Mesa Digitalizadora Wacom', 2199.00, 'Design', 8),
('Roteador TP-Link AX3000', 699.00, 'Rede', 35);
GO

-- Habilitar CDC no banco
EXEC sys.sp_cdc_enable_db;
GO

-- Habilitar CDC na tabela produtos
EXEC sys.sp_cdc_enable_table
    @source_schema = 'dbo',
    @source_name = 'produtos',
    @role_name = NULL,
    @supports_net_changes = 1;
GO

SELECT COUNT(*) as total_produtos FROM dbo.produtos;
GO
EOF

echo -e "${GREEN}✅ SQL Server populado com sucesso!${NC}"

# ============================================
# POSTGRESQL
# ============================================

print_step "🐘 Populando PostgreSQL"

podman exec -i poc-postgres psql -U postgres -d transacional << 'EOF'
-- Criar tabelas
DROP TABLE IF EXISTS vendas CASCADE;
DROP TABLE IF EXISTS clientes CASCADE;

CREATE TABLE clientes (
    id SERIAL PRIMARY KEY,
    nome VARCHAR(100) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    telefone VARCHAR(20),
    cidade VARCHAR(50),
    estado VARCHAR(2),
    data_cadastro TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE vendas (
    id SERIAL PRIMARY KEY,
    produto_id INT NOT NULL,
    cliente_id INT REFERENCES clientes(id),
    quantidade INT NOT NULL,
    valor DECIMAL(10,2) NOT NULL,
    data_venda TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Inserir clientes
INSERT INTO clientes (nome, email, telefone, cidade, estado) VALUES
('João Silva', 'joao.silva@email.com', '11-98765-4321', 'São Paulo', 'SP'),
('Maria Santos', 'maria.santos@email.com', '21-98765-4321', 'Rio de Janeiro', 'RJ'),
('Pedro Oliveira', 'pedro.oliveira@email.com', '31-98765-4321', 'Belo Horizonte', 'MG'),
('Ana Costa', 'ana.costa@email.com', '41-98765-4321', 'Curitiba', 'PR'),
('Carlos Souza', 'carlos.souza@email.com', '51-98765-4321', 'Porto Alegre', 'RS'),
('Juliana Lima', 'juliana.lima@email.com', '61-98765-4321', 'Brasília', 'DF'),
('Ricardo Alves', 'ricardo.alves@email.com', '71-98765-4321', 'Salvador', 'BA'),
('Fernanda Rocha', 'fernanda.rocha@email.com', '81-98765-4321', 'Recife', 'PE'),
('Paulo Martins', 'paulo.martins@email.com', '85-98765-4321', 'Fortaleza', 'CE'),
('Camila Ferreira', 'camila.ferreira@email.com', '11-91234-5678', 'São Paulo', 'SP');

-- Inserir vendas (últimos 30 dias)
INSERT INTO vendas (produto_id, cliente_id, quantidade, valor, data_venda)
SELECT 
    (RANDOM() * 9 + 1)::INT as produto_id,
    (RANDOM() * 9 + 1)::INT as cliente_id,
    (RANDOM() * 3 + 1)::INT as quantidade,
    (RANDOM() * 5000 + 100)::DECIMAL(10,2) as valor,
    CURRENT_TIMESTAMP - (RANDOM() * INTERVAL '30 days') as data_venda
FROM generate_series(1, 100);

-- Estatísticas
SELECT COUNT(*) as total_clientes FROM clientes;
SELECT COUNT(*) as total_vendas FROM vendas;
SELECT SUM(valor) as receita_total FROM vendas;

-- Configurar para CDC (Logical Replication)
ALTER TABLE clientes REPLICA IDENTITY FULL;
ALTER TABLE vendas REPLICA IDENTITY FULL;
EOF

echo -e "${GREEN}✅ PostgreSQL populado com sucesso!${NC}"

# ============================================
# MONGODB
# ============================================

print_step "🍃 Populando MongoDB"

podman exec -i poc-mongodb mongosh --quiet << 'EOF'
use testdb;

// Limpar coleção existente
db.usuarios.drop();

// Inserir usuários
db.usuarios.insertMany([
    {
        nome: "João Silva",
        email: "joao.silva@email.com",
        idade: 32,
        endereco: {
            rua: "Av. Paulista",
            numero: 1000,
            cidade: "São Paulo",
            estado: "SP",
            cep: "01310-100"
        },
        interesses: ["tecnologia", "games", "música"],
        ativo: true,
        data_cadastro: new Date()
    },
    {
        nome: "Maria Santos",
        email: "maria.santos@email.com",
        idade: 28,
        endereco: {
            rua: "Av. Atlântica",
            numero: 500,
            cidade: "Rio de Janeiro",
            estado: "RJ",
            cep: "22021-001"
        },
        interesses: ["viagens", "fotografia", "culinária"],
        ativo: true,
        data_cadastro: new Date()
    },
    {
        nome: "Pedro Oliveira",
        email: "pedro.oliveira@email.com",
        idade: 35,
        endereco: {
            rua: "Av. Afonso Pena",
            numero: 3000,
            cidade: "Belo Horizonte",
            estado: "MG",
            cep: "30130-009"
        },
        interesses: ["esportes", "cinema", "leitura"],
        ativo: true,
        data_cadastro: new Date()
    },
    {
        nome: "Ana Costa",
        email: "ana.costa@email.com",
        idade: 29,
        endereco: {
            rua: "Rua XV de Novembro",
            numero: 800,
            cidade: "Curitiba",
            estado: "PR",
            cep: "80020-310"
        },
        interesses: ["arte", "moda", "design"],
        ativo: true,
        data_cadastro: new Date()
    },
    {
        nome: "Carlos Souza",
        email: "carlos.souza@email.com",
        idade: 41,
        endereco: {
            rua: "Av. Borges de Medeiros",
            numero: 2000,
            cidade: "Porto Alegre",
            estado: "RS",
            cep: "90110-150"
        },
        interesses: ["negócios", "investimentos", "carros"],
        ativo: true,
        data_cadastro: new Date()
    }
]);

// Criar índices
db.usuarios.createIndex({ email: 1 }, { unique: true });
db.usuarios.createIndex({ "endereco.cidade": 1 });

// Estatísticas
print("Total de usuários:", db.usuarios.countDocuments());

// Criar collection de pedidos
db.pedidos.drop();

db.pedidos.insertMany([
    {
        usuario_email: "joao.silva@email.com",
        produtos: [
            { produto_id: 1, quantidade: 1, valor_unitario: 5999.99 },
            { produto_id: 2, quantidade: 2, valor_unitario: 349.90 }
        ],
        valor_total: 6699.79,
        status: "entregue",
        data_pedido: new Date(Date.now() - 5 * 24 * 60 * 60 * 1000)
    },
    {
        usuario_email: "maria.santos@email.com",
        produtos: [
            { produto_id: 4, quantidade: 1, valor_unitario: 1299.00 }
        ],
        valor_total: 1299.00,
        status: "em_transito",
        data_pedido: new Date(Date.now() - 2 * 24 * 60 * 60 * 1000)
    },
    {
        usuario_email: "pedro.oliveira@email.com",
        produtos: [
            { produto_id: 7, quantidade: 1, valor_unitario: 549.00 },
            { produto_id: 3, quantidade: 1, valor_unitario: 599.00 }
        ],
        valor_total: 1148.00,
        status: "processando",
        data_pedido: new Date()
    }
]);

print("Total de pedidos:", db.pedidos.countDocuments());
EOF

echo -e "${GREEN}✅ MongoDB populado com sucesso!${NC}"

# ============================================
# RESUMO
# ============================================

print_step "📊 RESUMO DOS DADOS CRIADOS"

echo ""
echo "🔵 SQL Server (vendas.dbo.produtos):"
podman exec poc-sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'SqlServer2024!' -d vendas -Q "SELECT COUNT(*) as total FROM produtos" -h -1 | grep -v "^$"

echo ""
echo "🐘 PostgreSQL (transacional):"
podman exec poc-postgres psql -U postgres -d transacional -t -c "SELECT 'Clientes: ' || COUNT(*) FROM clientes"
podman exec poc-postgres psql -U postgres -d transacional -t -c "SELECT 'Vendas: ' || COUNT(*) FROM vendas"

echo ""
echo "🍃 MongoDB (testdb):"
podman exec poc-mongodb mongosh --quiet --eval "use testdb; print('Usuários:', db.usuarios.countDocuments()); print('Pedidos:', db.pedidos.countDocuments());"

echo ""
echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${GREEN}✅ TODOS OS DADOS FORAM CRIADOS COM SUCESSO!${NC}"
echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo ""
echo -e "${YELLOW}💡 Próximos passos:${NC}"
echo "   1. Configure os conectores Debezium para CDC"
echo "   2. Execute o pipeline no Airflow"
echo "   3. Consulte os dados via Trino"
echo ""
-- ========================================
-- QUERIES TRINO - CONSULTAS FEDERADAS
-- ========================================
-- Execute estas queries no Trino CLI ou via interface web

-- ========================================
-- 1. EXPLORAÇÃO INICIAL
-- ========================================

-- Listar todos os catálogos disponíveis
SHOW CATALOGS;

-- Ver schemas de cada catálogo
SHOW SCHEMAS FROM postgresql;
SHOW SCHEMAS FROM sqlserver;
SHOW SCHEMAS FROM mongodb;
SHOW SCHEMAS FROM minio;
SHOW SCHEMAS FROM delta;

-- Ver tabelas em um schema específico
SHOW TABLES FROM postgresql.public;
SHOW TABLES FROM sqlserver.dbo;

-- ========================================
-- 2. CONSULTAS SIMPLES POR FONTE
-- ========================================

-- Consultar PostgreSQL
SELECT * 
FROM postgresql.public.vendas 
LIMIT 10;

-- Consultar SQL Server
SELECT * 
FROM sqlserver.dbo.produtos 
LIMIT 10;

-- Consultar MongoDB
SELECT * 
FROM mongodb.testdb.usuarios 
LIMIT 10;

-- Consultar MinIO (camada Gold)
SELECT * 
FROM minio.default.vendas_por_cliente 
LIMIT 10;

-- ========================================
-- 3. QUERIES FEDERADAS (JOIN ENTRE FONTES)
-- ========================================

-- Join entre PostgreSQL e SQL Server
SELECT 
    p.nome AS produto,
    p.preco,
    v.quantidade,
    v.data_venda,
    (p.preco * v.quantidade) AS valor_total
FROM sqlserver.dbo.produtos p
INNER JOIN postgresql.public.vendas v 
    ON p.id = v.produto_id
WHERE v.data_venda >= DATE '2024-01-01'
ORDER BY valor_total DESC
LIMIT 20;

-- Join triplo: SQL Server + PostgreSQL + MongoDB
SELECT 
    p.nome AS produto,
    c.nome AS cliente,
    u.email,
    v.quantidade,
    v.data_venda
FROM sqlserver.dbo.produtos p
INNER JOIN postgresql.public.vendas v ON p.id = v.produto_id
INNER JOIN postgresql.public.clientes c ON v.cliente_id = c.id
INNER JOIN mongodb.testdb.usuarios u ON c.email = u.email
WHERE v.data_venda >= CURRENT_DATE - INTERVAL '30' DAY
ORDER BY v.data_venda DESC;

-- ========================================
-- 4. ANÁLISES COM DATA LAKE (MinIO)
-- ========================================

-- Top 10 clientes por valor gasto (camada Gold)
SELECT 
    cliente,
    valor_total_gasto,
    total_compras,
    ticket_medio,
    segmento
FROM minio.default.vendas_por_cliente
ORDER BY valor_total_gasto DESC
LIMIT 10;

-- Análise temporal de vendas (camada Gold)
SELECT 
    ano,
    mes,
    total_transacoes,
    receita_mensal,
    ticket_medio_mensal,
    clientes_ativos
FROM minio.default.metricas_mensais
ORDER BY ano, mes;

-- Produtos mais vendidos (camada Gold)
SELECT 
    posicao_ranking,
    produto,
    receita_total,
    total_vendas,
    clientes_unicos
FROM minio.default.ranking_produtos
ORDER BY posicao_ranking
LIMIT 10;

-- ========================================
-- 5. ANÁLISES AVANÇADAS
-- ========================================

-- Comparar vendas do mês atual vs mês anterior
WITH vendas_mes_atual AS (
    SELECT 
        SUM(valor) AS total_atual
    FROM postgresql.public.vendas
    WHERE MONTH(data_venda) = MONTH(CURRENT_DATE)
      AND YEAR(data_venda) = YEAR(CURRENT_DATE)
),
vendas_mes_anterior AS (
    SELECT 
        SUM(valor) AS total_anterior
    FROM postgresql.public.vendas
    WHERE MONTH(data_venda) = MONTH(CURRENT_DATE - INTERVAL '1' MONTH)
      AND YEAR(data_venda) = YEAR(CURRENT_DATE - INTERVAL '1' MONTH)
)
SELECT 
    va.total_atual,
    vp.total_anterior,
    ((va.total_atual - vp.total_anterior) / vp.total_anterior * 100) AS percentual_variacao
FROM vendas_mes_atual va, vendas_mes_anterior vp;

-- Análise de Cohort - Retenção de clientes
WITH primeira_compra AS (
    SELECT 
        cliente_id,
        DATE_TRUNC('month', MIN(data_venda)) AS mes_primeira_compra
    FROM postgresql.public.vendas
    GROUP BY cliente_id
),
compras_mensais AS (
    SELECT 
        v.cliente_id,
        DATE_TRUNC('month', v.data_venda) AS mes_compra
    FROM postgresql.public.vendas v
)
SELECT 
    pc.mes_primeira_compra,
    DATE_DIFF('month', pc.mes_primeira_compra, cm.mes_compra) AS meses_desde_primeira_compra,
    COUNT(DISTINCT cm.cliente_id) AS clientes_ativos
FROM primeira_compra pc
JOIN compras_mensais cm ON pc.cliente_id = cm.cliente_id
GROUP BY pc.mes_primeira_compra, DATE_DIFF('month', pc.mes_primeira_compra, cm.mes_compra)
ORDER BY pc.mes_primeira_compra, meses_desde_primeira_compra;

-- ========================================
-- 6. QUERIES PARA VALIDAÇÃO DE DADOS
-- ========================================

-- Verificar qualidade dos dados - valores nulos
SELECT 
    COUNT(*) AS total_registros,
    COUNT(produto_id) AS com_produto,
    COUNT(cliente_id) AS com_cliente,
    COUNT(valor) AS com_valor,
    COUNT(*) - COUNT(produto_id) AS produto_nulo,
    COUNT(*) - COUNT(cliente_id) AS cliente_nulo,
    COUNT(*) - COUNT(valor) AS valor_nulo
FROM postgresql.public.vendas;

-- Detectar outliers em valores
SELECT 
    produto_id,
    valor,
    AVG(valor) OVER() AS valor_medio_geral,
    STDDEV(valor) OVER() AS desvio_padrao
FROM postgresql.public.vendas
WHERE valor > (SELECT AVG(valor) + 3 * STDDEV(valor) FROM postgresql.public.vendas)
ORDER BY valor DESC;

-- Comparar contagens entre camadas (Bronze vs Silver vs Gold)
SELECT 
    'Bronze' AS camada,
    COUNT(*) AS total_registros
FROM minio.default.vendas_bronze
UNION ALL
SELECT 
    'Silver' AS camada,
    COUNT(*) AS total_registros
FROM minio.default.vendas_normalized
UNION ALL
SELECT 
    'Gold - Fato' AS camada,
    COUNT(*) AS total_registros
FROM minio.default.fact_vendas;

-- ========================================
-- 7. QUERIES PARA DASHBOARDS
-- ========================================

-- KPIs principais do dia
SELECT 
    CURRENT_DATE AS data_referencia,
    COUNT(DISTINCT id) AS total_vendas_hoje,
    SUM(valor) AS receita_hoje,
    AVG(valor) AS ticket_medio_hoje,
    COUNT(DISTINCT cliente_id) AS clientes_unicos_hoje
FROM postgresql.public.vendas
WHERE DATE(data_venda) = CURRENT_DATE;

-- Vendas por hora do dia (últimas 24h)
SELECT 
    HOUR(data_venda) AS hora,
    COUNT(*) AS quantidade_vendas,
    SUM(valor) AS receita_hora
FROM postgresql.public.vendas
WHERE data_venda >= CURRENT_TIMESTAMP - INTERVAL '24' HOUR
GROUP BY HOUR(data_venda)
ORDER BY hora;

-- Top 5 produtos do dia
SELECT 
    p.nome AS produto,
    COUNT(v.id) AS quantidade_vendas,
    SUM(v.valor) AS receita_total
FROM postgresql.public.vendas v
JOIN sqlserver.dbo.produtos p ON v.produto_id = p.id
WHERE DATE(v.data_venda) = CURRENT_DATE
GROUP BY p.nome
ORDER BY receita_total DESC
LIMIT 5;

-- ========================================
-- 8. QUERIES PARA MACHINE LEARNING
-- ========================================

-- Dataset para previsão de vendas (features + target)
SELECT 
    EXTRACT(YEAR FROM data_venda) AS ano,
    EXTRACT(MONTH FROM data_venda) AS mes,
    EXTRACT(DAY FROM data_venda) AS dia,
    EXTRACT(DOW FROM data_venda) AS dia_semana,
    produto_id,
    cliente_id,
    valor AS target
FROM postgresql.public.vendas
WHERE data_venda >= DATE '2023-01-01';

-- RFM Analysis (Recency, Frequency, Monetary)
WITH rfm AS (
    SELECT 
        cliente_id,
        DATE_DIFF('day', MAX(data_venda), CURRENT_DATE) AS recencia,
        COUNT(*) AS frequencia,
        SUM(valor) AS monetario
    FROM postgresql.public.vendas
    WHERE data_venda >= CURRENT_DATE - INTERVAL '365' DAY
    GROUP BY cliente_id
)
SELECT 
    cliente_id,
    recencia,
    frequencia,
    monetario,
    NTILE(5) OVER (ORDER BY recencia DESC) AS r_score,
    NTILE(5) OVER (ORDER BY frequencia) AS f_score,
    NTILE(5) OVER (ORDER BY monetario) AS m_score
FROM rfm
ORDER BY monetario DESC;

-- ========================================
-- 9. QUERIES DE AUDITORIA
-- ========================================

-- Rastrear mudanças via CDC (dados do Debezium)
SELECT 
    operacao,
    COUNT(*) AS quantidade
FROM minio.default.vendas_bronze
GROUP BY operacao;

-- Verificar lag de processamento
SELECT 
    MAX(data_venda) AS ultima_venda_fonte,
    MAX(processed_at) AS ultima_processamento_silver,
    DATE_DIFF('minute', MAX(data_venda), MAX(processed_at)) AS lag_minutos
FROM postgresql.public.vendas v
CROSS JOIN minio.default.vendas_normalized s;

-- ========================================
-- 10. VIEWS MATERIALIZADAS (Criar quando necessário)
-- ========================================

-- Criar view para facilitar queries recorrentes
CREATE OR REPLACE VIEW vendas_completas AS
SELECT 
    v.id AS venda_id,
    v.data_venda,
    p.nome AS produto,
    p.preco AS preco_produto,
    c.nome AS cliente,
    c.email AS email_cliente,
    v.quantidade,
    v.valor AS valor_total,
    (v.valor / v.quantidade) AS preco_unitario_venda
FROM postgresql.public.vendas v
JOIN sqlserver.dbo.produtos p ON v.produto_id = p.id
JOIN postgresql.public.clientes c ON v.cliente_id = c.id;

-- Usar a view
SELECT * FROM vendas_completas 
WHERE data_venda >= CURRENT_DATE - INTERVAL '7' DAY
ORDER BY data_venda DESC;

-- ========================================
-- DICAS DE PERFORMANCE
-- ========================================

/*
1. Use LIMIT em queries exploratórias
2. Filtre dados o mais cedo possível (pushdown)
3. Prefira dados da camada Gold para análises
4. Use particionamento ao escrever dados
5. Execute ANALYZE TABLE periodicamente
6. Monitore queries lentas no Trino UI
*/

-- Exemplo de query otimizada com filtros antecipados
SELECT 
    produto,
    SUM(receita_total) AS receita_produto
FROM (
    SELECT 
        p.nome AS produto,
        v.valor AS receita_total
    FROM sqlserver.dbo.produtos p
    INNER JOIN postgresql.public.vendas v ON p.id = v.produto_id
    WHERE v.data_venda >= DATE '2024-01-01'  -- Filtro aplicado cedo
      AND v.valor > 0
) subquery
GROUP BY produto
HAVING SUM(receita_total) > 1000
ORDER BY receita_produto DESC;
# Data Pipeline Store Analytics

Pipeline end-to-end de dados utilizando Apache Airflow, dbt e PostgreSQL para análise de vendas de e-commerce.

## Sumário

1. [Visão Geral](#visão-geral)
2. [Arquitetura](#arquitetura)
3. [Requisitos](#requisitos)
4. [Setup do Ambiente](#setup-do-ambiente)
5. [Execução do Pipeline](#execução-do-pipeline)
6. [Modelo Dimensional](#modelo-dimensional)
7. [Slowly Changing Dimensions (SCD)](#slowly-changing-dimensions-scd)
8. [Qualidade de Dados](#qualidade-de-dados)
9. [Monitoramento e Logs](#monitoramento-e-logs)
10. [Queries de Análise](#queries-de-análise)
11. [Decisões Técnicas e Trade-offs](#decisões-técnicas-e-trade-offs)
12. [Estrutura do Projeto](#estrutura-do-projeto)

---

## Visão Geral

Este projeto implementa um pipeline de dados completo que extrai informações de uma API de e-commerce (Fake Store API), transforma os dados em um modelo dimensional Star Schema e disponibiliza tabelas otimizadas para análise de vendas.

### Principais Funcionalidades

- Extração incremental de dados via API REST
- Transformação de dados com dbt (staging, marts, snapshots)
- Modelo dimensional com Star Schema
- Implementação de SCD Type 2 usando dbt snapshots
- Testes automatizados de qualidade de dados
- Logs estruturados em JSON
- Monitoramento de freshness e integridade

### Stack Tecnológico

- **Orquestração**: Apache Airflow (Astronomer)
- **Transformação**: dbt Core 1.8+
- **Banco de Dados**: PostgreSQL 13+
- **Linguagem**: Python 3.12
- **Infraestrutura**: Docker

---

## Arquitetura

### Camadas do Pipeline

```
┌─────────────────────────────────────────────────────────────┐
│                     FONTE DE DADOS                          │
│                  Fake Store API (REST)                      │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                  CAMADA RAW (JSONB)                         │
│  Schema: raw                                                │
│  Tables: raw_store__products, raw_store__users,             │
│          raw_store__categories, raw_store__carts            │
│  Estratégia: Append-only com extracted_at                  │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│               CAMADA STAGING (Views)                        │
│  Schema: store_staging                                      │
│  Responsabilidade: Normalização JSONB para relacional       │
│  Transformações: Casting, extração de campos nested         │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│              CAMADA MARTS (Tables)                          │
│  Schema: store_marts                                        │
│  Dimensões: dim_date, dim_products, dim_users               │
│  Fatos: fact_cart_items, fact_sales_summary                 │
│                                                             │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│            CAMADA SNAPSHOTS (SCD Type 2)                    │
│  Schema: store_snapshots                                    │
│  Tables: snapshot_products, snapshot_users                  │
│  Estratégia: Timestamp-based com dbt snapshots              │
└─────────────────────────────────────────────────────────────┘
```

### Fluxo de Execução da DAG

```
create_raw_tables
        │
        ▼
┌───────────────────────────────────┐
│  Extrações Paralelas (4 tasks)   │
│  - extract_products               │
│  - extract_categories             │
│  - extract_users                  │
│  - extract_carts                  │
└───────────────┬───────────────────┘
                │
                ▼
           dbt_run
    (staging + marts)
                │
                ▼
        dbt_snapshots
         (SCD Type 2)
                │
                ▼
           dbt_test
     (validações completas)
```

---

## Setup do Ambiente

### 1. Clone do Repositório

```bash
git clone https://github.com/gabriellybc/data-pipeline-astro-dbt.git
cd data-pipeline-astro-dbt
```

### 2. Instalar Astronomer CLI

```bash
# macOS/Linux
curl -sSL install.astronomer.io | sudo bash -s

# Verificar instalação
astro version
```

### 3. Iniciar Ambiente Airflow

```bash
# Iniciar containers
astro dev start

# Verificar status
astro dev ps
```

Isso irá iniciar:
- Airflow Webserver: http://localhost:8080
- Postgres: localhost:5432
- Scheduler, Triggerer, Workers

Credenciais padrão:
- Username: `admin`
- Password: `admin`

### 4. Configurar Conexão PostgreSQL

A conexão `postgres_default` já está configurada automaticamente:

```
Host: postgres
Port: 5432
Schema: postgres
Login: postgres
Password: postgres
```

---

## Execução do Pipeline

### Execução Manual via Airflow UI

1. Acesse http://localhost:8080
2. Faça login com admin/admin
3. Encontre a DAG `store_pipeline_complete`
4. Clique no botão "Play" (trigger DAG)
5. Acompanhe a execução no Graph View

### Execução Programada

A DAG está configurada para rodar diariamente:

```python
schedule='@daily'
start_date=datetime(2025, 1, 26)
```

### Execução via CLI

```bash
# Trigger manual
astro dev run dags trigger store_pipeline_complete

# Testar DAG
astro dev run dags test store_pipeline_complete
```

### Execução de Comandos dbt Isolados

```bash
# Entrar no container
docker exec -it <scheduler-container-id> bash

# Navegar para projeto dbt
cd /usr/local/airflow/include/dbt

# Executar modelos específicos
dbt run --select staging
dbt run --select marts
dbt snapshot
dbt test

# Documentação
dbt docs generate
dbt docs serve --port 8001
```

### Validação de Sucesso

Após execução bem-sucedida, verifique:

1. **Airflow UI**: Todas as tasks em verde
2. **Logs estruturados**: JSON com métricas de execução
3. **Banco de dados**: Tabelas criadas nos schemas corretos

```sql
-- Verificar schemas
SELECT schema_name FROM information_schema.schemata 
WHERE schema_name LIKE 'store%';

-- Contar registros
SELECT 'dim_products' as table_name, count(*) FROM store_marts.dim_products
UNION ALL
SELECT 'dim_users', count(*) FROM store_marts.dim_users
UNION ALL
SELECT 'fact_cart_items', count(*) FROM store_marts.fact_cart_items;
```

---

## Modelo Dimensional

### Dimensões

#### dim_date (Calendário)

Dimensão de tempo com granularidade diária de 2019 a 2030.

**Principais Atributos**:
- `date_key`: Chave primária (DATE)
- `year`, `quarter`, `month`, `day`: Hierarquia temporal
- `day_of_week_name_pt`: Nome do dia em português
- `is_weekend`: Flag booleana
- `week_of_year`: Número da semana (1-53)

**Uso**: Permite análises temporais por dia, semana, mês, trimestre e ano.

#### dim_products (Produtos)

Dimensão SCD Type 1 que mantém apenas a versão mais recente dos produtos.

**Principais Atributos**:
- `product_id`: Chave primária
- `product_name`: Nome capitalizado
- `product_price`: Preço atual
- `category_name`: Categoria do produto
- `rating_rate`, `rating_count`: Métricas de avaliação
- `price_range`: Categorização (Baixo/Médio/Alto)
- `popularity_level`: Categorização (Alta/Média/Baixa)

**Transformações Aplicadas**:
- Capitalização de nomes via macro `capitalize_name()`
- Classificação de preço em ranges
- Classificação de popularidade baseada em avaliações

#### dim_users (Usuários)

Dimensão SCD Type 1 que mantém apenas a versão mais recente dos usuários.

**Principais Atributos**:
- `user_id`: Chave primária
- `first_name`, `last_name`, `full_name`: Nomes capitalizados
- `email`: Email validado via regex
- `address_*`: Atributos de endereço completo
- `address_completeness`: Flag de qualidade (Completo/Incompleto)

**Transformações Aplicadas**:
- Validação de email via macro `validate_email()`
- Capitalização de nomes e endereços
- Normalização de geolocalização

### Fatos

#### fact_cart_items (Grain Atômico)

Tabela de fatos com grain de uma linha por item em cada carrinho.

**Métricas Aditivas**:
- `quantity`: Quantidade do produto
- `unit_price`: Preço unitário
- `line_total`: Valor total da linha (quantity * unit_price)

**Métricas Semi-Aditivas**:
- `product_rating`: Rating do produto no momento
- `product_review_count`: Contagem de reviews

**Flags Binários** (para agregações):
- `is_bulk_purchase`: Compra com quantidade > 1
- `is_premium_item`: Produto com preço > 200

**Atributos Degenerados**:
- `transaction_timestamp`: Data/hora completa
- `transaction_hour`: Hora da transação (0-23)

#### fact_sales_summary (Agregado)

Tabela de fatos agregada por data, usuário e produto.

**Métricas Agregadas**:
- `total_quantity`: Soma de quantidades
- `total_revenue`: Soma de receitas
- `avg_unit_price`: Preço médio
- `transaction_count`: Contagem de transações
- `unique_carts`: Carrinhos distintos

**Uso**: Análises agregadas com melhor performance.

### Views Analíticas

#### vw_sales_analysis

View desnormalizada que combina todas as dimensões e fatos para facilitar análises ad-hoc.

#### vw_pipeline_monitoring

View de monitoramento que rastreia:
- Freshness dos dados raw (última extração)
- Health dos snapshots (contagem de versões ativas)
- Métricas dos fatos (contagem de registros)

---

## Slowly Changing Dimensions (SCD)

### Estratégia Implementada

O projeto utiliza **dbt snapshots** para implementar SCD Type 2 de forma nativa e automatizada.

### Configuração dos Snapshots

#### snapshot_products

```sql
{% snapshot snapshot_products %}
{{
    config(
      target_schema='snapshots',
      unique_key='product_id',
      strategy='timestamp',
      updated_at='loaded_at',
      invalidate_hard_deletes=True,
    )
}}

select * from {{ ref('dim_products') }}

{% endsnapshot %}
```

#### snapshot_users

Mesma estrutura, capturando mudanças em `dim_users`.

### Colunas Gerenciadas pelo dbt

O dbt adiciona automaticamente:

- `dbt_scd_id`: Hash MD5 único de cada versão
- `dbt_valid_from`: Timestamp de início de validade
- `dbt_valid_to`: Timestamp de fim de validade (NULL para versão atual)
- `dbt_updated_at`: Timestamp da última atualização

### Uso em Análises Point-in-Time

```sql
-- Exemplo: Produtos ativos em uma data específica
SELECT 
    product_id,
    product_name,
    product_price,
    dbt_valid_from,
    dbt_valid_to
FROM store_snapshots.snapshot_products
WHERE '2026-01-15' BETWEEN dbt_valid_from 
                       AND COALESCE(dbt_valid_to, '9999-12-31');
```

### fact_cart_items_snapshot

Fato que utiliza snapshots para joins point-in-time:

```sql
-- JOIN com snapshot usando dbt_valid_from
from stg_carts as c
inner join snapshot_products as p
    on c.product_id = p.product_id
    and c.cart_date >= p.dbt_valid_from
    and c.cart_date < COALESCE(p.dbt_valid_to, '9999-12-31')
```

### Decisão: Snapshots das Marts

Os snapshots capturam **dados das marts** (após transformações) e não da staging porque:

1. **Mudanças de Negócio**: Capturamos valores já transformados (preços categorizados, nomes capitalizados)
2. **Consistência**: Evitamos recriar SCD falsos quando mudamos macros
3. **Performance**: Dados já processados e otimizados
4. **Auditoria**: Rastreamos versões do dado como entregue ao usuário final

---

## Qualidade de Dados

### Estratégia de Testes

O projeto implementa testes em todas as camadas usando dbt tests.

#### Testes de Staging

Validações básicas de normalização:

```yaml
# Exemplo: stg_store__products
columns:
  - name: product_id
    tests:
      - unique
      - not_null
      - dbt_utils.accepted_range:
          min_value: 1
  
  - name: price
    tests:
      - not_null
      - dbt_utils.accepted_range:
          min_value: 0
          max_value: 10000
  
  - name: rating_rate
    tests:
      - dbt_utils.accepted_range:
          min_value: 0
          max_value: 5
          inclusive: true
```

#### Testes de Marts

Validações de integridade referencial e regras de negócio:

```yaml
# Exemplo: fact_cart_items
columns:
  - name: user_id
    tests:
      - not_null
      - relationships:
          to: ref('dim_users')
          field: user_id
  
  - name: quantity
    tests:
      - dbt_utils.accepted_range:
          min_value: 1
```

#### Testes de Snapshots

Validações específicas de SCD:

```yaml
# Exemplo: snapshot_products
columns:
  - name: dbt_scd_id
    tests:
      - unique
      - not_null
  
  - name: dbt_valid_from
    tests:
      - not_null
```

### Execução dos Testes

Todos os testes são executados automaticamente após `dbt_snapshots` na DAG:

```
dbt_run → dbt_snapshots → dbt_test
```

### Macros de Validação

#### capitalize_name()

Garante consistência na capitalização de nomes:

```sql
{% macro capitalize_name(name_column) %}
    initcap(lower(trim({{ name_column }})))
{% endmacro %}
```

Testes implícitos:
- Remove espaços extras
- Normaliza case
- Null-safe

#### validate_email()

Valida formato de email com regex:

```sql
{% macro validate_email(email_column) %}
    case
        when {{ email_column }} is null or trim({{ email_column }}) = '' 
            then null
        when {{ email_column }} !~ '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$' 
            then null
        else lower(trim({{ email_column }}))
    end
{% endmacro %}
```

Retorna NULL para emails inválidos, permitindo identificar problemas de qualidade.

### Validação de Freshness

A view `vw_pipeline_monitoring` rastreia freshness:

```sql
SELECT 
    'raw_products' as source,
    MAX(extracted_at) as last_extraction,
    EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX(extracted_at)))/3600 as hours_since_last_extraction
FROM raw.raw_store__products
```

Permite alertas quando dados estão desatualizados.

---

## Monitoramento e Logs

### Logs Estruturados

Todos os logs são emitidos em formato JSON para facilitar parsing e análise.

#### Estrutura de Log da Extração

```python
logger.info(json.dumps({
    "message": "Extraction completed",
    "endpoint": endpoint,
    "table": table,
    "record_count": record_count,
    "duration_seconds": round(duration, 2),
    "status": "success"
}))
```

Exemplo de saída:

```json
{
  "message": "Extraction completed",
  "endpoint": "products",
  "table": "raw.raw_store__products",
  "record_count": 20,
  "duration_seconds": 1.47,
  "status": "success"
}
```

#### Logs de Erro

```json
{
  "message": "Extraction failed",
  "endpoint": "products",
  "table": "raw.raw_store__products",
  "error": "403 Client Error: Forbidden",
  "duration_seconds": 0.23,
  "status": "failed"
}
```

### View de Monitoramento

`vw_pipeline_monitoring` consolida métricas de saúde:

```sql
WITH raw_freshness AS (
    SELECT 
        'products' as entity,
        MAX(extracted_at) as last_update,
        COUNT(*) as total_extractions
    FROM raw.raw_store__products
),
snapshot_health AS (
    SELECT 
        'products' as entity,
        COUNT(*) as total_versions,
        COUNT(*) FILTER (WHERE dbt_valid_to IS NULL) as active_versions
    FROM store_snapshots.snapshot_products
),
fact_metrics AS (
    SELECT 
        COUNT(*) as total_cart_items,
        SUM(line_total) as total_revenue,
        COUNT(DISTINCT user_id) as unique_users
    FROM store_marts.fact_cart_items
)
SELECT * FROM raw_freshness
UNION ALL SELECT * FROM snapshot_health
UNION ALL SELECT * FROM fact_metrics;
```

### Métricas Rastreadas

1. **Extração**:
   - Duração de cada endpoint
   - Contagem de registros extraídos
   - Taxa de sucesso/falha
   - Tamanho da resposta em bytes

2. **Transformação dbt**:
   - Logs nativos do dbt (run, test, snapshot)
   - Tempo de compilação
   - Número de modelos processados

3. **Qualidade**:
   - Testes falhados vs passados
   - Warnings de freshness
   - Contagem de registros NULL em campos críticos

### Alertas Recomendados

Embora não implementados neste projeto, os seguintes alertas são recomendados:

1. **Freshness**: Dados raw com mais de 25 horas (schedule @daily)
2. **Testes**: Qualquer teste falhado em produção
3. **Performance**: Tasks com duração > 5 minutos
4. **Volume**: Variação > 50% na contagem de registros

---

## Queries de Análise

### 1. Top Produtos por Receita

```sql
SELECT 
    p.product_name,
    p.category_name,
    SUM(f.line_total) as total_revenue,
    SUM(f.quantity) as total_quantity,
    COUNT(DISTINCT f.cart_id) as total_orders,
    AVG(f.unit_price) as avg_price
FROM store_marts.fact_cart_items f
INNER JOIN store_marts.dim_products p
    ON f.product_id = p.product_id
GROUP BY p.product_name, p.category_name
ORDER BY total_revenue DESC
LIMIT 10;
```

### 2. Análise de Vendas por Período

```sql
SELECT 
    d.year,
    d.month,
    d.month_name,
    COUNT(DISTINCT f.cart_id) as total_orders,
    SUM(f.line_total) as total_revenue,
    AVG(f.line_total) as avg_order_value,
    COUNT(DISTINCT f.user_id) as unique_customers
FROM store_marts.fact_cart_items f
INNER JOIN store_marts.dim_date d
    ON f.date_key = d.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;
```

### 3. Perfil de Clientes (RFM Simplificado)

```sql
WITH customer_metrics AS (
    SELECT 
        u.user_id,
        u.full_name,
        u.email,
        MAX(f.date_key) as last_purchase_date,
        COUNT(DISTINCT f.cart_id) as frequency,
        SUM(f.line_total) as monetary_value
    FROM store_marts.fact_cart_items f
    INNER JOIN store_marts.dim_users u
        ON f.user_id = u.user_id
    GROUP BY u.user_id, u.full_name, u.email
)
SELECT 
    user_id,
    full_name,
    email,
    last_purchase_date,
    frequency,
    monetary_value,
    CASE 
        WHEN frequency >= 5 AND monetary_value >= 500 THEN 'VIP'
        WHEN frequency >= 3 OR monetary_value >= 300 THEN 'Regular'
        ELSE 'Casual'
    END as customer_segment
FROM customer_metrics
ORDER BY monetary_value DESC;
```

### 4. Análise de Comportamento por Dia da Semana

```sql
SELECT 
    d.day_of_week_name_pt,
    COUNT(DISTINCT f.cart_id) as total_orders,
    SUM(f.line_total) as total_revenue,
    AVG(f.line_total) as avg_order_value,
    SUM(CASE WHEN f.is_bulk_purchase = 1 THEN 1 ELSE 0 END) as bulk_purchases
FROM store_marts.fact_cart_items f
INNER JOIN store_marts.dim_date d
    ON f.date_key = d.date_key
GROUP BY d.day_of_week_name_pt, d.day_of_week
ORDER BY d.day_of_week;
```

### 5. Evolução de Preços (usando SCD)

```sql
SELECT 
    product_id,
    product_name,
    product_price,
    dbt_valid_from,
    dbt_valid_to,
    COALESCE(
        LAG(product_price) OVER (PARTITION BY product_id ORDER BY dbt_valid_from),
        product_price
    ) as previous_price,
    product_price - COALESCE(
        LAG(product_price) OVER (PARTITION BY product_id ORDER BY dbt_valid_from),
        product_price
    ) as price_change
FROM store_snapshots.snapshot_products
WHERE product_id = 1
ORDER BY dbt_valid_from;
```

### 6. Análise de Categorias

```sql
SELECT 
    p.category_name,
    COUNT(DISTINCT p.product_id) as total_products,
    SUM(f.line_total) as total_revenue,
    AVG(p.product_price) as avg_product_price,
    AVG(p.rating_rate) as avg_rating,
    SUM(f.quantity) as total_units_sold
FROM store_marts.fact_cart_items f
INNER JOIN store_marts.dim_products p
    ON f.product_id = p.product_id
GROUP BY p.category_name
ORDER BY total_revenue DESC;
```

### 7. Análise de Sazonalidade

```sql
SELECT 
    d.quarter,
    d.month_name,
    COUNT(DISTINCT f.cart_id) as total_orders,
    SUM(f.line_total) as total_revenue,
    AVG(SUM(f.line_total)) OVER (PARTITION BY d.quarter) as quarter_avg_revenue
FROM store_marts.fact_cart_items f
INNER JOIN store_marts.dim_date d
    ON f.date_key = d.date_key
GROUP BY d.quarter, d.month, d.month_name
ORDER BY d.month;
```

### 8. Produtos Nunca Comprados

```sql
SELECT 
    p.product_id,
    p.product_name,
    p.category_name,
    p.product_price,
    p.rating_rate
FROM store_marts.dim_products p
LEFT JOIN store_marts.fact_cart_items f
    ON p.product_id = f.product_id
WHERE f.product_id IS NULL
ORDER BY p.product_price DESC;
```

---

## Decisões Técnicas e Trade-offs

### 1. Carga Incremental vs Full Refresh

**Decisão**: Implementar **append-only na camada raw** + **full refresh nas transformações**.

**Justificativa**:

Camada Raw (append-only):
- Mantém histórico completo de extrações
- Permite auditoria de mudanças nos dados da API
- Facilita troubleshooting de inconsistências
- Adiciona apenas 1 registro por extração por endpoint

Camada Staging/Marts (full refresh):
- Simplicidade de implementação e manutenção
- Evita complexidade de merge/upsert
- Dados source são pequenos (menos de 1000 registros total)
- Performance adequada para volume atual
- Reduz risco de estados inconsistentes

**Trade-off Aceito**: Reprocessamento completo a cada execução vs complexidade de lógica incremental.

**Quando Revisar**: Se o volume de dados crescer para > 100k registros ou tempo de execução > 10 minutos.

### 2. dbt Snapshots vs SCD Manual

**Decisão**: Utilizar **dbt snapshots nativos** para SCD Type 2.

**Vantagens**:
- Gerenciamento automático de colunas dbt_valid_from/to
- Detecção de mudanças via hash MD5
- Menos código custom para manter
- Integração nativa com dbt test
- Padrão de mercado amplamente documentado

**Desvantagens**:
- Menos controle granular sobre lógica de versionamento
- Requer snapshot separado de cada dimensão
- Adiciona overhead de storage (colunas extras)

**Alternativa Considerada**: Implementação manual com window functions e row_number, descartada por complexidade e manutenibilidade.

### 3. Snapshots da Staging vs Marts

**Decisão**: Snapshots capturam **dados das marts** após transformações.

**Justificativa**:
- Capturamos o estado "business-ready" dos dados
- Mudanças em macros não criam versões falsas
- Consistência com o que usuários finais veem
- Facilita auditoria de valores entregues

**Trade-off**: Não capturamos mudanças no dado "cru" da API, apenas após transformações. Se a API mudar estrutura, perdemos histórico raw.

**Mitigação**: Camada raw append-only preserva JSONs originais para eventual reprocessamento.

### 4. Star Schema vs Snowflake Schema

**Decisão**: Implementar **Star Schema puro**.

**Justificativa**:
- Simplicidade de queries (menos joins)
- Melhor performance em agregações
- Modelo mais intuitivo para analistas
- Desnormalização aceitável dado volume pequeno
- PostgreSQL otimizado para este padrão

**Trade-off Aceito**: Duplicação de dados (ex: category_name em dim_products) vs performance de queries.

### 5. Views vs Tables em Marts

**Decisão**: **Tables materializadas** para dims e facts, **views** apenas para análises ad-hoc.

**Justificativa**:
- Performance: Tabelas eliminam recomputação
- Snapshots: Requerem tabelas físicas como source
- Testes: Mais rápidos em tabelas
- Constraints: Só funcionam em tabelas

### 6. Testes Nativos dbt vs Great Expectations

**Decisão**: Utilizar apenas **testes nativos do dbt** + **dbt_utils**.

**Justificativa**:
- Integração zero-config com pipeline dbt
- Suficiente para validações críticas
- Evita dependência externa
- Logs integrados no dbt test

**Limitações Aceitas**:
- Sem testes estatísticos avançados
- Sem profiling automático de dados
- Menos flexibilidade em regras customizadas

**Quando Revisar**: Se necessitarmos de validações probabilísticas ou drift detection.

### 7. Logs JSON vs Logs Texto

**Decisão**: **Logs estruturados em JSON**.

**Vantagens**:
- Parsing automático por ferramentas (Datadog, Splunk, etc)
- Queries estruturadas em logs
- Métricas facilmente extraíveis
- Padronização de campos

**Overhead**: Maior verbosidade vs readability humana.

**Implementação**: Função helper `log_structured()` para consistência.

### 8. Cosmos DbtTaskGroup vs BashOperator

**Decisão**: Utilizar **Cosmos DbtTaskGroup**.

**Vantagens**:
- Gerenciamento automático de dependências entre modelos dbt
- Graph view no Airflow reflete estrutura dbt
- Paralelização automática de modelos independentes
- Logs integrados por modelo

**Desvantagens**:
- Configuração mais complexa (RenderConfig, ExecutionConfig)
- Debugging menos direto
- Versão do Cosmos precisa ser compatível com dbt

**Trade-off**: Complexidade de setup vs visibilidade e paralelização.

### 9. Materialização de dim_date

**Decisão**: **Gerar dim_date com dbt_utils.date_spine** ao invés de popular via script Python.

**Justificativa**:
- Idempotência: Sempre regenera calendário completo
- Versionamento: Lógica no código SQL/dbt
- Auditabilidade: Mudanças rastreadas via Git
- Consistência: Usa mesma stack de transformação

**Limitação**: Requer dbt_utils como dependência.

### 10. Extração Via API vs Database Replication

**Decisão**: **Extração via API REST** com retry logic.

**Contexto**: Fake Store API pública sem acesso direto ao banco.

**Headers Cloudflare**: Adicionados headers de User-Agent e Accept para contornar WAF.

**Retry Logic**:
```python
retries=1
retry_delay=timedelta(minutes=0.5)
```

**Trade-off**: Latência de rede e rate limiting vs simplicidade de acesso.

### 11. Schema Separation

**Decisão**: **4 schemas separados** (raw, staging, marts, snapshots).

**Vantagens**:
- Isolamento lógico de camadas
- Permissões granulares (usuários leitura só em marts)
- Facilita drop/recreate de ambientes
- Organização clara de responsabilidades

**Overhead**: Mais objetos para gerenciar no banco.

### 12. Testes vs Constraints de Banco

**Decisão Inicial**: Tentar implementar **constraints físicas (PK/FK)** via post-hooks dbt.

**Resultado**: **Removido** após erros de compilação com `{{ this }}` em YAML.

**Decisão Final**: Confiar em **testes dbt de relacionamento** sem constraints físicas.

**Justificativa**:
- Testes dbt garantem integridade na pipeline
- Constraints físicas complicam drop/recreate de tabelas
- Overhead de constraint checking em INSERTs
- Snapshot tables não suportam FKs (múltiplas versões)

**Trade-off Aceito**: Sem enforcement de integridade no banco vs complexidade de manutenção.

---

## Estrutura do Projeto

```
data-pipeline-astro-dbt/
├── dags/
│   └── store_pipeline_complete.py       # DAG principal do Airflow
│
├── include/
│   ├── dbt/
│   │   ├── dbt_project.yml              # Configuração do projeto dbt
│   │   ├── profiles.yml                 # Profile de conexão PostgreSQL
│   │   ├── packages.yml                 # Dependências (dbt_utils)
│   │   │
│   │   ├── models/
│   │   │   ├── staging/
│   │   │   │   └── store/
│   │   │   │       ├── _sources.yml           # Sources da camada raw
│   │   │   │       ├── stg_store__products.sql
│   │   │   │       ├── _stg_store__products.yml
│   │   │   │       ├── stg_store__users.sql
│   │   │   │       ├── _stg_store__users.yml
│   │   │   │       ├── stg_store__categories.sql
│   │   │   │       ├── _stg_store__categories.yml
│   │   │   │       ├── stg_store__carts.sql
│   │   │   │       └── _stg_store__carts.yml
│   │   │   │
│   │   │   └── marts/
│   │   │       ├── dim_date.sql
│   │   │       ├── _dim_date.yml
│   │   │       ├── dim_products.sql
│   │   │       ├── _dim_products.yml
│   │   │       ├── dim_users.sql
│   │   │       ├── _dim_users.yml
│   │   │       ├── fact_cart_items.sql
│   │   │       ├── _fact_cart_items.yml
│   │   │       ├── fact_sales_summary.sql
│   │   │       ├── _fact_sales_summary.yml
│   │   │       ├── fact_cart_items_snapshot.sql
│   │   │       ├── _fact_cart_items_snapshot.yml
│   │   │       ├── vw_sales_analysis.sql
│   │   │       ├── _vw_sales_analysis.yml
│   │   │       ├── vw_pipeline_monitoring.sql
│   │   │       └── _vw_pipeline_monitoring.yml
│   │   │
│   │   ├── snapshots/
│   │   │   ├── snapshot_products.sql
│   │   │   ├── _snapshot_products.yml
│   │   │   ├── snapshot_users.sql
│   │   │   └── _snapshot_users.yml
│   │   │
│   │   └── macros/
│   │       ├── capitalize_name.sql      # Macro de capitalização
│   │       ├── validate_email.sql       # Macro de validação de email
│   │       └── get_day_of_week_pt.sql   # Macro de tradução de dia
│   │
│   └── extractors/
│       └── api_extractor.py             # Cliente HTTP para Fake Store API
│
├── docs/
│   ├── DBT_SNAPSHOTS.md                 # Documentação de snapshots
│   ├── MONITORING.md                    # Guia de monitoramento
│   └── PROJECT_STRUCTURE.md             # Estrutura detalhada
│
├── tests/                               # (removido - usamos dbt tests)
│
├── Dockerfile                           # Imagem customizada Astronomer
├── packages.txt                         # Pacotes sistema (apt-get)
├── requirements.txt                     # Dependências Python
├── airflow_settings.yaml                # Configurações Airflow
└── README.md                            # Este arquivo
```

### Principais Componentes

#### DAG (Airflow)

**store_pipeline_complete.py**: Orquestra todo o pipeline com as seguintes responsabilidades:

1. Criação de schemas e tabelas raw
2. Extração paralela de 4 endpoints da API
3. Transformações dbt (staging + marts)
4. Snapshots SCD Type 2
5. Testes automatizados

#### Extractor (Python)

**api_extractor.py**: Cliente HTTP reutilizável com:
- Headers customizados para Cloudflare
- Logging estruturado
- Tratamento de erros

#### Models dbt

**Staging**: Normalização JSONB → Relacional
- Apenas casting e extração de campos
- Sem transformações de negócio
- Filtro por última extração

**Marts**: Transformações de negócio
- Macros de capitalização e validação
- Atributos derivados
- Joins com dimensões

**Snapshots**: Histórico SCD Type 2
- Estratégia timestamp
- Invalidação de hard deletes
- Source nas marts

#### Macros dbt

**capitalize_name()**: INITCAP + LOWER + TRIM
**validate_email()**: Regex + null handling
**get_day_of_week_pt()**: Tradução de dia da semana

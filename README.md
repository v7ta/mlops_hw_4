# MLOps HW 4

Проект демонстрирует потоковую обработку данных транзакций с использованием Apache Kafka и ClickHouse.

### Компоненты:
- **Apache Kafka** - брокер сообщений для потоковой передачи данных
- **Apache Zookeeper** - координатор для Kafka
- **ClickHouse** - колоночная СУБД для аналитики
- **Python Producer** - скрипт для загрузки CSV в Kafka

## Требования

- Docker >= 20.10
- Docker Compose >= 2.0
- 4+ GB свободной RAM
- train.csv в ./train_data

## Быстрый старт

### 1. Запуск инфраструктуры

```bash
# Клонируйте репозиторий
git clone <repo-url>
cd mlops_3

# Запустите все сервисы
docker-compose up -d
```

### 2. Проверка статуса сервисов

```bash
docker-compose ps
```

Все сервисы должны иметь статус `healthy` или `running`.

### 3. Инициализация таблиц ClickHouse

```bash
docker exec -it clickhouse bash -c "chmod +x /scripts/init_clickhouse.sh && /scripts/init_clickhouse.sh"
```

### 4. Запуск Producer (загрузка данных в Kafka)

Producer автоматически запускается при `docker-compose up`. Проверьте логи:

```bash
docker logs -f kafka_producer
```

Или запустите вручную:

```bash
docker-compose up producer
```

### 5. Проверка данных в ClickHouse

```bash
# Подключение к ClickHouse
docker exec -it clickhouse clickhouse-client

# Проверка количества записей
SELECT count() FROM transactions.transactions;

# Просмотр примера данных
SELECT * FROM transactions.transactions LIMIT 5;
```

### 6. Выполнение аналитического запроса

```bash
# Запуск запроса и экспорт в CSV
docker exec -it clickhouse bash -c "chmod +x /scripts/run_query.sh && /scripts/run_query.sh"

# Результат сохранен в scripts/result.csv
cat scripts/result.csv
```

Или выполните запрос вручную:

```bash
docker exec -it clickhouse clickhouse-client --query "
SELECT
    us_state,
    cat_id AS category,
    amount AS max_amount
FROM transactions.transactions
WHERE (us_state, amount) IN (
    SELECT
        us_state,
        max(amount) AS max_amount
    FROM transactions.transactions
    GROUP BY us_state
)
ORDER BY us_state
FORMAT CSVWithNames
"
```

### DDL Скрипты

#### Базовый DDL (`scripts/ddl.sql`)
Создает базовую структуру:
- `transactions_kafka` - Kafka Engine таблица
- `transactions` - MergeTree таблица для хранения
- `transactions_mv` - Materialized View для переноса данных

#### Оптимизированный DDL (`scripts/ddl_optimized.sql`)
Включает оптимизации:
- **LowCardinality** для колонок с низкой кардинальностью (state, category, gender)
- **Специализированные кодеки сжатия** (DoubleDelta, Gorilla, ZSTD)
- **Вторичные индексы** (minmax для amount, bloom_filter для cat_id)
- **Проекции** для ускорения агрегаций по штатам
- **Оптимальный ORDER BY** (us_state, cat_id, transaction_time)

### Аналитический запрос (`scripts/query_max_transaction_by_state.sql`)

Находит категорию с максимальной транзакцией для каждого штата:

```sql
SELECT
    us_state,
    cat_id AS category,
    amount AS max_amount
FROM transactions.transactions
WHERE (us_state, amount) IN (
    SELECT
        us_state,
        max(amount) AS max_amount
    FROM transactions.transactions
    GROUP BY us_state
)
ORDER BY us_state;
```

## Остановка и очистка

```bash
# Остановка контейнеров
docker-compose down

# Полная очистка (включая данные)
docker-compose down -v
```
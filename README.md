# Modern Data Lakehouse Pipeline (Orders & Cohort Analytics)

Полноценный E2E пайплайн обработки и аналитики данных на открытом стеке **Apache Iceberg**, **Project Nessie**, **Trino**, **dbt Core** и **Dagster**. Проект реализует архитектуру Medallion (Bronze / Silver / Gold) поверх S3-совместимого хранилища с регламентным обслуживанием таблиц, контролем качества через Data Contracts, BI-визуализацией в **Apache Superset** и выдачей витрин через **FastAPI**.

---

## Технологический стек

* **Язык программирования:** Python 3.10
* **Оркестрация:** Dagster (Software-Defined Assets, Jobs, Schedules) + PostgreSQL (метабаза)
* **Хранение и формат таблиц:** S3Mock, Apache Iceberg (ACID, Schema Evolution, Time Travel), Apache Parquet
* **Каталог метаданных:** Project Nessie (Git-like версионирование таблиц)
* **Вычислительный движок (Compute):** Trino
* **Трансформации и Data Quality:** dbt-core (`dbt-trino`), Data Contracts, SQL-тесты
* **Data Serving и BI:** FastAPI (Pydantic), Apache Superset + PostgreSQL
* **Генерация данных:** Faker
* **Инфраструктура:** Docker, Docker Compose

---

## Архитектура пайплайна

Пайплайн спроектирован по многослойной архитектуре **Medallion** с разделением хранения сырой истории (Append-only) и очищенного аналитического слоя (Incremental MERGE).

```text
[ Extract: Faker Generator ] ──► Генерация сырых JSON-заказов (с эмуляцией дублей и шумных данных)
              │
              ▼
 [ Load: Trino Ingestion ] ────► iceberg.bronze.br_orders (Append-only, raw_payload + метаданные)
              │
              ▼
   [ dbt: Staging Layer ] ─────► iceberg.staging.stg_orders (Парсинг JSON, каст типов)
              │
              ▼
    [ dbt: Silver Layer ] ─────► iceberg.silver.slv_orders (Incremental MERGE, дедупликация, Source of Truth)
              │
              ▼
     [ dbt: Gold Layer ] ──────► Витрины: gld_orders_daily, gld_orders_rolling_metrics, gld_user_cohorts
              │
              ├──────────────────────────────┬──────────────────────────────┐
              ▼                              ▼                              ▼
    [ Apache Superset ]              [ FastAPI Service ]          [ Dagster Maintenance ]
  (Интерактивный дашборд)        (Paginated REST API /docs)     (Optimize / Expire / Orphan)
```

---

##  Визуализация и мониторинг (Dagster — Superset — API)

### 1. Граф зависимостей (Asset Lineage) в Dagster
Полный сквозной пайплайн от генерации сырых JSON-данных и загрузки в `bronze` до инкрементальной сборки `silver`, построения витрин `gold` (с проверкой dbt-тестов) и регламентного обслуживания таблиц Iceberg (`optimize`, `expire_snapshots`, `remove_orphan_files`).

![dagster_lineage.png](readme_img/dagster_lineage.png)

### 2. Аналитический дашборд в Apache Superset
Витрины уровня `gold`, подключённые к Superset поверх Trino: ключевые KPI, сравнение дневной выручки со скользящим средним за 7 дней, распределение по категориям и каналам привлечения, а также тепловая карта когортного удержания (Cohort Retention Heatmap).

![superset_dashboard.png](readme_img/superset_dashboard.png)

### 3. Выдача данных через REST API (FastAPI)
Пример запроса с фильтрацией по датам, статусу и валюте (`GET /api/v1/orders/daily?currency=EUR&status=paid&limit=2&offset=0`):

![api_answer.png](readme_img/api_answer.png)

---

## Ключевые инженерные решения

### 1. Медальонная архитектура (Medallion Architecture)
* **Bronze (`iceberg.bronze.br_orders`):** Неизменяемый архив сырых событий в режиме *append-only*. Записи сохраняются как нераспакованный JSON (`raw_payload`) вместе с техническими полями `_ingested_at` и `_batch_id`, что обеспечивает воспроизводимость и возможность полного пересчёта (replay) при изменении бизнес-логики.
* **Staging (`iceberg.staging.stg_orders`):** Буферный слой первичной распаковки вложенных JSON-структур (`json_extract_scalar`) и приведения полей к строгим типам данных Trino (`TIMESTAMP WITH TIME ZONE`, `BIGINT`, `DOUBLE`).
* **Silver (`iceberg.silver.slv_orders`):** Очищенный и дедуплицированный **Source of Truth** для аналитики. Реализован как инкрементальная модель (`materialized='incremental'`, `incremental_strategy='merge'`, `unique_key='order_id'`):
  * Нормализует строковые поля (`TRIM`, приведение регистра, конвертация пустых строк в `NULL`).
  * Выполняет дедупликацию внутри батча через оконную функцию `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, _ingested_at DESC)`, корректно обрабатывая как полные дубли, так и поздние обновления статусов заказов.
  * Партиционирован по месяцам (`month(created_at)`) и отсортирован по `['order_id', 'updated_at']`.
* **Gold (`iceberg.gold.*`):** Слой агрегированных бизнес-витрин. Из-за компактного объёма таблиц партиционирование намеренно отключено во избежание проблемы мелких файлов (small files problem), применена сортировка (`sorted_by`) по основным разрезам фильтрации.

### 2. Data Quality и Data Contracts
* На уровне `slv_orders` включена защита от неконтролируемого изменения схемы источника (`on_schema_change='fail'`) и настроены тесты уникальности и полноты первичного ключа (`unique`, `not_null` на `order_id`).
* Для всех витрин Gold-слоя активированы **dbt Model Contracts** (`contract: enforced: true`), гарантирующие строгое соблюдение типов колонок и отсутствие `NULL` в ключевых метриках перед публикацией данных в BI и API.

### 3. Регламентное обслуживание Apache Iceberg
В Dagster выделена отдельная группа ассетов (`maintenance`) для предотвращения деградации производительности чтения из-за мелких Parquet-файлов и накопления старых снапшотов:
* `ALTER TABLE ... EXECUTE optimize` — компактизация мелких файлов в таблицах Silver и Gold.
* `ALTER TABLE ... EXECUTE expire_snapshots(retention_threshold => '7d')` — удаление устаревших снапшотов старше 7 дней.
* `ALTER TABLE ... EXECUTE remove_orphan_files(retention_threshold => '7d')` — очистка неиспользуемых файлов в S3.

### 4. Изолированный доступ к данным (REST API + BI)
* **FastAPI (`api/`):** Предоставляет внешним сервисам контролируемый доступ к Gold-витринам с валидацией запросов (Pydantic), фильтрацией и пагинацией (`limit`/`offset`) без прямого подключения потребителей к базе данных.
* **Apache Superset:** Подключён к Trino для визуализации ключевых метрик (дневная выручка vs 7-дневное скользящее среднее, распределение по категориям и каналам привлечения, тепловая карта когортного удержания).

---

## 📁 Навигация по репозиторию

```text
Modern-Data-Lakehouse/
├── .dagster_home/   # Конфигурация инстанса Dagster (dagster.yaml -> Postgres)
├── api/             # REST API сервис (FastAPI) поверх витрин Gold-слоя
├── dagster_etl/     # Оркестрация: ассеты загрузки, интеграция с dbt, джобы обслуживания Iceberg
├── dbt/             # Модели трансформаций (staging / silver / gold), тесты, контракты и макросы
├── docker/          # docker-compose.yml и конфигурации Trino, Nessie, S3Mock, Superset, Postgres
├── etl/             # Генерация сырых JSON-данных (Faker) и батчевая загрузка в Bronze
└── .env_example     # Шаблон переменных окружения
```


---

## 📊 Описание витрин данных (Gold Layer)

### 1. `iceberg.gold.gld_orders_daily`
Дневная агрегированная витрина заказов и выручки в разрезе статуса, валюты, категории товаров, страны и канала привлечения пользователя:
* `orders_count`, `unique_buyers_count`, `total_units`
* `gross_revenue` (валовая выручка до скидок), `net_revenue` (чистая выручка с учётом `discount_pct`), `avg_order_value` (средний чек)

### 2. `iceberg.gold.gld_orders_rolling_metrics`
Временные ряды и оконные метрики по валютам (исключая отменённые и возвращённые заказы):
* `prev_day_revenue` и `dod_revenue_change_pct` — выручка прошлого дня и динамика день-к-дню (`LAG`)
* `rolling_7d_revenue` и `rolling_7d_avg_revenue` — скользящая сумма и среднее за 7 календарных дней (`RANGE BETWEEN INTERVAL '6' DAY PRECEDING`)
* `mtd_cumulative_revenue` — накопительная выручка с начала месяца (`Month-to-Date`)

### 3. `iceberg.gold.gld_user_cohorts`
Когортная витрина удержания пользователей по месяцу регистрации (`cohort_month`), каналу привлечения и валюте:
* `cohort_size`, `months_since_signup`, `active_users`
* `retention_rate_pct` — процент удержания когорты в $N$-й месяц жизни
* `cohort_revenue` и `revenue_per_cohort_user` — выручка когорты и средний доход на пользователя когорты

---

## Быстрый запуск

Все команды выполняются из **корня репозитория** (`Modern-Data-Lakehouse/`).

### 1. Клонирование и настройка окружения
```bash
git clone https://github.com/Dertyxly/Modern-Data-Lakehouse.git
cd Modern-Data-Lakehouse
cp .env_example .env
```

### 2. Запуск инфраструктуры через Docker Compose
Явно передаём `--env-file .env`, чтобы контейнеры подхватили переменные из корня проекта:
```bash
docker compose -f docker/docker-compose.yml --env-file .env up -d --build
```
*(Опционально: для запуска только ETL-стека без Superset и API можно указать конкретные сервисы: `... up -d s3mock nessie trino dagster-postgres`).*

### 3. Подготовка Python-окружения и переменных
Установите зависимости, загрузите переменные из `.env` в текущую сессию терминала и укажите локальные пути для **Dagster** и **dbt**:

**Windows (PowerShell):**
```powershell
pip install -r requirements.txt
Get-Content .\.env | ForEach-Object { if ($_ -match '^\s*([^#=]+?)\s*=\s*(.*)\s*$') { [Environment]::SetEnvironmentVariable($matches[1], $matches[2].Trim('"').Trim("'"), 'Process') } }
$env:DAGSTER_HOME = (Resolve-Path ".\.dagster_home").Path
$env:DBT_PROFILES_DIR = (Resolve-Path ".\dbt").Path
```

**Linux / macOS (Bash):**
```bash
pip install -r requirements.txt
set -a && source .env && set +a
export DAGSTER_HOME=$(pwd)/.dagster_home
export DBT_PROFILES_DIR=$(pwd)/dbt
```

### 4. Проверка dbt и запуск оркестратора Dagster
```bash
dbt debug --project-dir ./dbt
dagster dev -f dagster_etl/definitions.py
```

### 5. Доступ к веб-интерфейсам сервисов
* **Dagster UI:** `http://localhost:3000` (запуск джоб `orders_job` и `maintenance_job`)
* **Trino Web UI:** `http://localhost:8080`
* **Apache Superset:** `http://localhost:8088` (логин: `admin`, пароль: `admin`, URI подключения к Trino: `trino://admin@trino:8080/iceberg`)
* **FastAPI Swagger UI:** `http://localhost:8000/docs`
* **Project Nessie API:** `http://localhost:19120/api/v2`
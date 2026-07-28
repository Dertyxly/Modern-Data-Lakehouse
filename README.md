# User Sync ETL Pipeline 


Модульный пайплайн обработки данных с оркестрацией в **Apache Airflow** и батчевой загрузкой в **PostgreSQL**. Проект симулирует регулярную инкрементальную симуляцию выгрузки пользовательских данных, их очистку, валидацию качества (Data Quality) и сохранение в базах данных.

---

##  Технологический стек

* **Язык программирования:** Python 3.11
* **Оркестрация:** Apache Airflow 2.10.0
* **Обработка данных:** Pandas, Parquet
* **Базы данных и ORM:** PostgreSQL 13, SQLAlchemy, Psycopg2
* **Генерация данных:** Faker
* **Инфраструктура:** Docker, Docker Compose

---

##  Архитектура пайплайна

Пайплайн спроектирован по паттерну модульного ETL (Extract, Transform, Validate, Load) с промежуточным сохранением промежуточных состояний (Data Staging) на диске. Это предотвращает перегрузку метабазы Airflow (XCom) при передаче больших объемов данных.

```text
[ Инициализация БД ]
         │
         ▼
[ Extract Task ] ────► Сохранение raw_users.json (Staging)
         │
         ▼
[ Transform Task ] ───► Сохранение transformed.parquet (Staging)
         │
         ▼
[ Validate Task ] ────► Сохранение validated.parquet (Staging)
         │
         ▼
  [ Load Task ] ──────► Батчевая запись в PostgreSQL (Chunk size = 1000)
         │
         ▼
[ Cleanup Task ] ────► Удаление временных Staging-файлов
```
---


## Ключевые особенности проекта
Инкрементальная загрузка (Incremental Load):
Перед каждой генерацией/выгрузкой данных через get_max_user_id() запрашивается текущий MAX(user_id) из PostgreSQL, что позволяет генерировать/загружать только новые записи без дублирования.

Оптимизация XCom в Airflow (File-based Staging):
Между задачами передаются только строковые пути к файлам на диске (JSON и Parquet). Сами датафреймы не передаются через XCom, защищая системную БД Airflow от OOM-ошибок.

Проверка качества данных (Data Quality Validation):

Автоматическое удаление дубликатов по user_id.

Фильтрация битых записей (устранение NULL значений в ключевых атрибутах, например country).

Оптимизация записи в БД:
Данные загружаются пакетно (chunksize=1000 / 250), что минимизирует количество накладных расходов при выполнении INSERT запросов к PostgreSQL.

Контейнеризация:
Весь сервис (Airflow Webserver, Scheduler, Инициализаторы и PostgreSQL) разворачивается в изолированном Docker-окружении через docker-compose.


---

## 📁 Структура проекта

```
User_Sync_ETL_1/
├── dags/
│   ├── data_staging/           # Директория для временных Parquet/JSON файлов
│   ├── user_sync_dag.py        # DAG Airflow (базовый)
│   └── user_sync_dag_2.py      # DAG Airflow (file-based с очисткой staging)
├── database/
│   ├── connection.py           # Настройка подключения SQLAlchemy
│   └── queries.py              # DDL и DML функции (create_tables, get_max_user_id)
├── etl/
│   ├── extract.py              # Выгрузка / генерация данных (Faker)
│   ├── transform.py            # Приведение типов, нормализация наименований
│   ├── validate.py             # Очистка дубликатов и проверки на Null
│   └── load.py                 # Батчевая запись в Postgres
├── sql/
│   └── create_tables.sql       # DDL скрипт создания целевой таблицы etl_test
├── .env_example                # Шаблон переменных окружения
├── docker-compose.yaml         # Конфигурация Docker контейнеров Airflow и Postgres
├── config.py                   # Загрузка env-переменных и настройка логгера
└── requirements.txt            # Зависимости Python
```

---

## 🚀 Быстрый запуск

### 1. Клонирование репозитория

```bash
git clone [https://github.com/your-username/User_Sync_ETL_1.git](https://github.com/your-username/User_Sync_ETL_1.git)
cd User_Sync_ETL_1
```

### 2. Настройка переменных окружения
Создайте файл .env на основе примера:

```bash
cp .env_example .env
```
Заполните параметры подключения к вашей локальной или контейнеризированной базе данных в .env:

```angular2html
DB_USER=your_postgres_user
DB_PASSWORD=your_secure_password
DB_HOST=localhost
DB_PORT=5432
DB_NAME=your_database_name
```

### 3. Запуск через Docker Compose
Запустите все сервисы Airflow и PostgreSQL в фоновом режиме:

```bash
docker-compose up -d --build
```

### 4. Доступ к интерфейсу Airflow


**URL: http://localhost:8080**

**Логин: airflow**

**Пароль: airflow**

Включите DAG user_sync_etl_file_based в веб-интерфейсе для старта автоматической синхронизации каждые 5 минут.


---


## Схема таблицы данных (etl_test)

```sql
CREATE TABLE IF NOT EXISTS etl_test (
    user_id INT PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    username VARCHAR(100),
    email VARCHAR(150) NOT NULL,
    country VARCHAR(100) NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);
```
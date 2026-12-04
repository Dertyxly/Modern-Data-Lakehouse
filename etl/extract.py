from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import random
import uuid

from faker import Faker
import pandas as pd

# Настраиваем базовый вывод логов в консоль: время, уровень (INFO/WARNING/ERROR) и текст сообщения.
# Это нужно, чтобы видеть прогресс генерации и сохранения файлов при запуске скрипта.
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
)


def build_pools(fake: Faker, now: datetime, num_users: int = 1500) -> dict:
  """Готовим пулы пользователей и справочники для быстрой генерации.

  Зачем это нужно:
  Если каждый раз при генерации заказа заново звать Faker для имён/городов/дат,
  на 15-50 тысячах строк это будет заметно дольше. Плюс нам нужен ограниченный
  пул пользователей (например, 1500 человек), чтобы у одних и тех же людей
  было по несколько заказов, а при повторных запусках встречались знакомые ID.
  """
  # Жёстко связываем страну и её города, чтобы не было абсурда вроде "Токио в Канаде"
  # или "Казань в Германии". Позже по этим полям можно делать аналитику по странам/городам.
  country_city_map = {
      "Russia": ["Moscow", "Saint Petersburg", "Kazan", "Novosibirsk", "Yekaterinburg"],
      "United States": ["New York", "Austin", "Seattle", "Chicago"],
      "Germany": ["Berlin", "Munich", "Hamburg"],
      "United Kingdom": ["London", "Manchester", "Bristol"],
      "Canada": ["Toronto", "Vancouver", "Montreal"],
      "Netherlands": ["Amsterdam", "Rotterdam"],
  }
  countries = list(country_city_map.keys())

  # Каналы привлечения пользователей и их "веса" (вероятности).
  # Сумма весов = 1.0 (100%): organic встречается чаще всего (35%), email — реже (8%).
  # Это нужно для реалистичной аналитики: какие каналы приводят больше заказов и денег.
  channels = ["organic", "paid_search", "paid_social", "referral", "email"]
  channel_weights = [0.35, 0.28, 0.17, 0.12, 0.08]

  # Создаём словарь пользователей: ключ — user_id (1001..2500), значение — профиль пользователя.
  users = {}
  for uid in range(1001, 1001 + num_users):
    country = random.choice(countries)
    city = random.choice(country_city_map[country])

    # Дата регистрации пользователя — в пределах последнего года до текущего момента.
    # Позже это пригодится для когортного анализа (например, как покупают "новички" vs "старички").
    signup_dt = now - timedelta(days=random.randint(1, 365))

    users[uid] = {
        "user_id": uid,
        "full_name": fake.name(),
        "email": fake.email(),
        "country": country,
        "city": city,
        "signup_at": signup_dt.isoformat(),
        "acquisition_channel": random.choices(channels, weights=channel_weights)[
            0
        ],
    }

  # Возвращаем единый словарь со всеми заготовками, чтобы не собирать их заново на каждой итерации
  return {
      "users": users,
      "user_ids": list(users.keys()),
      "categories": [
          "electronics",
          "home",
          "books",
          "clothing",
          "gaming",
          "subscriptions",
      ],
      "payment_methods": ["card", "sbp", "paypal", "bank_transfer"],
      "currencies": ["RUB", "USD", "EUR", "GBP"],
      "statuses": [
          "created",
          "paid",
          "shipped",
          "delivered",
          "cancelled",
          "refunded",
      ],
      # Вероятности статусов заказов: большинство заказов доходит до оплаты/доставки,
      # но часть отменяется или уходит в возврат (будет удобно считать конверсию и возвраты).
      "status_weights": [0.05, 0.20, 0.15, 0.42, 0.10, 0.08],
      "now": now,
  }


def generate_raw_orders(num_records: int = 15000) -> list[dict]:
  """Генерирует список 'сырых' записей о заказах (как будто пришёл ответ от внешнего API).

  Без фиксированного seed: каждый запуск даёт свежий батч, а в order_id добавляется
  метка времени запуска и хвост uuid, чтобы ID не пересекались между прогонами.
  На выходе отдаёт только список словарей (JSON-структуру) без записи на диск.
  """
  fake = Faker()
  now = datetime.now(timezone.utc)
  run_stamp = now.strftime("%Y%m%d%H%M%S")
  pools = build_pools(fake, now=now)
  records = []

  for idx in range(1, num_records + 1):
    # Берём случайного пользователя из пула ID
    user_id = random.choice(pools["user_ids"])

    # Делаем .copy(), чтобы изменения страны/шума в одном заказе не портили базовый словарь пользователя
    # для всех остальных заказов этого же user_id
    base_user = pools["users"][user_id].copy()

    # Специально добавляем "грязь" в сырые данные, как это бывает в реальных источниках:
    # на слое Bronze мы это НЕ чистим, а чистку/нормализацию будем тренировать дальше в dbt.
    if idx % 15 == 0:
      base_user["country"] = None  # пустое значение (null)
    elif idx % 23 == 0:
      base_user["country"] = base_user["country"].lower()  # разный регистр ("russia")
    elif idx % 37 == 0:
      base_user["country"] = "  " + base_user["country"] + "  "  # лишние пробелы по краям

    # Время создания заказа: случайно за последние 60 дней
    created_dt = now - timedelta(
        days=random.randint(0, 60),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
    )

    # Время обновления статуса: всегда не раньше создания (0..72 часа после created_dt),
    # но не позже "сейчас"
    updated_dt = created_dt + timedelta(
        hours=random.randint(0, 72), minutes=random.randint(0, 59)
    )
    if updated_dt > now:
      updated_dt = now

    # Количество товаров и цена за штуку: по ним в аналитике можно считать сумму заказа и средний чек
    quantity = random.choices(
        [1, 2, 3, 4, 5], weights=[0.65, 0.20, 0.08, 0.04, 0.03]
    )[0]
    unit_price = round(random.uniform(5.0, 800.0), 2)
    discount_pct = random.choice([0, 0, 0, 5, 10, 15, 20])
    currency = random.choices(
        pools["currencies"], weights=[0.40, 0.30, 0.18, 0.12]
    )[0]

    # Иногда кладём None в цену, чтобы потом проверить, как ведут себя расчёты и тесты в dbt
    if idx % 101 == 0:
      unit_price = None

    # Уникальный ID заказа для каждого запуска
    unique_tail = uuid.uuid4().hex[:6]
    order_id = f"ORD-{run_stamp}-{idx:06d}-{unique_tail}"

    # Собираем один объект заказа с вложенным блоком "user" внутри
    record = {
        "order_id": order_id,
        "created_at": created_dt.isoformat(),
        "updated_at": updated_dt.isoformat(),
        "status": random.choices(
            pools["statuses"], weights=pools["status_weights"]
        )[0],
        "payment_method": random.choice(pools["payment_methods"]),
        "currency": currency,
        "product_category": random.choice(pools["categories"]),
        "quantity": quantity,
        "unit_price": unit_price,
        "discount_pct": discount_pct,
        "user": base_user,
    }
    records.append(record)

  # Добавляем искусственные дубликаты в конец списка, чтобы потом в слое Silver
  # потренировать логику дедупликации (удаление полных дублей и выбор свежей версии по updated_at)
  if len(records) >= 20:
    records.append(records[5].copy())  # точный дубль
    records.append(records[12].copy())  # ещё один точный дубль

    # Дубль с тем же order_id, но изменённым статусом и более свежим updated_at
    dup_modified = records[19].copy()
    dup_modified["status"] = "refunded"
    dup_modified["updated_at"] = now.isoformat()
    records.append(dup_modified)

  logging.info(f"Generated {len(records)} raw order records (run={run_stamp}).")
  return records


# Закомментированный блок для локального теста и ручного просмотра результата:
# раскомментируй его, если хочешь сохранить JSON и распакованный Parquet в tmp_preview
# и посмотреть сводку прямо в консоли.

# if __name__ == "__main__":
#   # Уникальный короткий идентификатор запуска (например, 'a1b2c3d4')
#   batch_id = uuid.uuid4().hex[:8]
#   out_dir = Path("tmp_preview")
#   out_dir.mkdir(parents=True, exist_ok=True)
#
#   # Генерируем 15 000 записей (сырой JSON / список словарей)
#   raw_records = generate_raw_orders(num_records=15000)
#
#   # Сохраняем сырой JSON в tmp_preview
#   json_path = out_dir / f"orders_raw_{batch_id}.json"
#   with json_path.open("w", encoding="utf-8") as f:
#     json.dump(raw_records, f, ensure_ascii=False, indent=2)
#
#   # Переводим JSON в DataFrame, разворачиваем вложенный блок `user` в плоские колонки
#   # и добавляем технические метаданные загрузки
#   df_bronze = pd.json_normalize(raw_records)
#   df_bronze["_ingested_at"] = datetime.now(timezone.utc).isoformat()
#   df_bronze["_batch_id"] = batch_id
#
#   # Сохраняем распакованный Parquet в tmp_preview (индекс pandas не пишем)
#   parquet_path = out_dir / f"orders_bronze_{batch_id}.parquet"
#   df_bronze.to_parquet(parquet_path, index=False)
#   logging.info(
#       f"Saved raw JSON to {json_path} and unpacked Parquet to {parquet_path}."
#   )
#
#   # Быстрая проверка результата через pandas, чтобы глазами убедиться, что всё ок
#   print("\n--- SHAPE (строки, столбцы) ---")
#   print(df_bronze.shape)
#
#   print("\n--- HEAD (первые 3 строки по ключевым колонкам) ---")
#   cols = [
#       "order_id",
#       "created_at",
#       "status",
#       "currency",
#       "unit_price",
#       "user.user_id",
#       "user.country",
#       "user.city",
#   ]
#   print(df_bronze[cols].head(3).to_string())
#
#   print("\n--- DUPLICATES BY order_id ---")
#   print("Duplicate order_id count:", df_bronze["order_id"].duplicated().sum())
#
#   print("\n--- NULLS IN KEY COLUMNS ---")
#   print(df_bronze[["unit_price", "user.country"]].isna().sum())
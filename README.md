# Сервис модерации объявлений

Учебный HTTP API на FastAPI для проверки объявлений по простому правилу.

## Установка и запуск

```bash
git clone https://github.com/petermukh/backend-moderation-homework.git
cd backend-moderation-homework
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait postgres
pgmigrate -d db -t latest migrate
fastapi dev
```

В Windows виртуальное окружение активируется командой `.venv\Scripts\activate`.
Если `pip` собирает зависимость `psycopg2` из исходников, для установки нужен
`pg_config` из клиентских пакетов PostgreSQL.
При запуске FastAPI создаёт документацию API по адресу `http://127.0.0.1:8000/docs`.

## Метод `POST /predict`

Метод принимает JSON-объект со всеми обязательными полями:

| Поле | Тип | Проверка |
| --- | --- | --- |
| `seller_id` | целое число | больше нуля |
| `is_verified_seller` | булево значение | строго `true` или `false` |
| `item_id` | целое число | больше нуля |
| `name` | строка | непустая после удаления пробелов по краям |
| `description` | строка | непустая после удаления пробелов по краям |
| `category` | целое число | больше нуля |
| `images_qty` | целое число | не меньше нуля |

Ответ содержит **только одно булево значение**, без объекта-обёртки:

- `true` — у объявления есть нарушение;
- `false` — нарушения нет.

Подтверждённый продавец всегда получает `false`. У неподтверждённого продавца
нарушение есть только тогда, когда нет изображений (`images_qty == 0`).
Остальные поля проверяются, но пока не влияют на решение.

Успешный запрос возвращает HTTP 200, некорректные входные данные — HTTP 400,
неожиданная ошибка при предсказании — HTTP 500.

Пример запроса:

```bash
curl -X POST http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{"seller_id":1,"is_verified_seller":false,"item_id":2,"name":"Книга","description":"Книга в хорошем состоянии","category":3,"images_qty":0}'
```

Ответ: `true`.

## Метод `POST /simple_predict`

Передайте положительный целочисленный `item_id` в параметрах запроса.
Сервис одним SQL-запросом получает объявление и сведения о продавце из PostgreSQL.
Метод возвращает `true` или `false` по тому же правилу, что `POST /predict`.
При некорректном или отсутствующем `item_id` ответ будет HTTP 400.
Если объявления с таким идентификатором нет, ответ будет HTTP 404.

```bash
curl -X POST 'http://127.0.0.1:8000/simple_predict?item_id=1'
```

Подставьте идентификатор существующего объявления. Для ручной проверки можно
создать продавца и объявление, а затем взять `id` из `RETURNING id`.

```bash
docker compose exec -T postgres psql -U postgres -d hw <<'SQL'
WITH seller AS (
    INSERT INTO users (first_name, last_name)
    VALUES ('Анна', 'Иванова')
    RETURNING id
)
INSERT INTO items (seller_id, name, description, category, images_qty)
SELECT id, 'Книга', 'Книга в хорошем состоянии', 3, 0 FROM seller
RETURNING id;
SQL
```

По умолчанию приложение подключается к базе `hw` на `localhost:5435`.
Для другой базы задайте `DATABASE_URL` и укажите те же параметры в конфигурации миграций.

## Устройство проекта и тесты

`routers.py` принимает HTTP-запрос и обрабатывает ошибку предсказания.
`services.py` содержит правило модерации. `repositories.py` хранит текущий
порог для числа изображений. `schemas.py` проверяет входные данные.

`database.py` управляет подключением PostgreSQL, а миграции находятся в
`db/migrations/`. Тесты `test_simple_predict.py` используют PostgreSQL и удаляют
созданные фикстурами записи после каждого теста. Запускайте их после применения миграции.

```bash
python -m pytest test_predict.py test_service.py test_simple_predict.py
```

# Сервис модерации объявлений

Учебный HTTP API на FastAPI для проверки объявлений по простому правилу.

## Установка и запуск

```bash
git clone --branch hw4-background-moderation https://github.com/petermukh/backend-moderation-homework.git
cd backend-moderation-homework
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

В Windows виртуальное окружение активируется командой `.venv\Scripts\activate`.
Если `pip` собирает зависимость `psycopg2` из исходников, для установки нужен
`pg_config` из клиентских пакетов PostgreSQL.
При запуске FastAPI создаёт документацию API по адресу `http://127.0.0.1:8000/docs`.
Redpanda Console доступна на `http://localhost:8080`. Для другого адреса брокера
задайте `KAFKA_BOOTSTRAP`, по умолчанию используется `localhost:9092`.

В трёх отдельных терминалах с активированным виртуальным окружением запустите
API, relay и воркер соответственно.

```bash
fastapi dev
```

```bash
python -m jobs.outbox_relay
```

```bash
python -m jobs.moderation_worker
```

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

## Асинхронная модерация

Создайте задачу для существующего объявления.

```bash
curl -X POST http://127.0.0.1:8000/async_predict \
  -H 'Content-Type: application/json' \
  -d '{"item_id":1}'
```

HTTP 202 с телом `{"task_id":1,"status":"pending"}` означает, что задача и
событие сохранены в одной транзакции PostgreSQL. Kafka для приёма запроса не нужна.
Подставьте полученный `task_id`, чтобы проверить результат.

```bash
curl http://127.0.0.1:8000/moderation_result/1
```

Ответ содержит `task_id`, `status`, `is_violation` и `error_message`.
Поле `is_violation` заполнено при `completed`, а `error_message` — при `failed`.
Отсутствующее объявление или задача дают HTTP 404. Ошибки валидации дают HTTP 400.

Relay публикует события в `moderation.requests` с ключом `item_id`. Воркер
пропускает уже обработанные `event_id`, повторяет временные ошибки до трёх попыток
и сохраняет необработанные сообщения в `moderation.requests.dlq`.
После удаления объявления задача сохраняет исходный `item_id`, чтобы воркер мог
пометить её как `failed`. При сбое между подтверждением Kafka и коммитом PostgreSQL
повторная публикация возможна, в том числе в DLQ.

## Аудит и мониторинг

`/predict` и `/simple_predict` записывают решения в `logs/predictions.jsonl` после
ответа. При перезапуске процесса сразу после ответа запись из `BackgroundTasks`
может потеряться. Для задач модерации нужна сохранность между перезапусками,
поэтому задача и outbox фиксируются в PostgreSQL перед ответом.

На Linux или macOS замените путь в `jobs/crontab.example` на абсолютный путь к
проекту и добавьте строку в `crontab -e`. Раз в пять минут скрипт пишет в
`logs/moderation_monitor.log` одну строку JSON с числом и возрастом ожидающих
задач и событий, числом ошибок за последний час и флагом `alert`. Флаг включается,
если самая старая задача ждёт больше 10 минут. Разовый запуск выполняется командой
`python -m jobs.moderation_monitor`.

## Тесты

Запускайте тесты после запуска PostgreSQL и применения миграций. Kafka для тестов
не требуется. Тесты фоновой модерации создают временную схему PostgreSQL для
каждой проверки с базой.

```bash
python -m pytest test_predict.py test_service.py test_simple_predict.py test_async_moderation.py
```

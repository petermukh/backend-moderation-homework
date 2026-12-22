# Модерация объявлений

FastAPI проверяет объявление сразу или ставит его в очередь Redpanda. Нарушение
(`true`) есть у неподтверждённого продавца, если у объявления нет фотографий.
Подтверждённый продавец всегда получает `false`.

**[Скринкаст · 1 мин 14 с](docs/demo.mp4)** · [Логи одного запроса](docs/trace.jsonl) ·
[Сообщение Kafka](docs/event.json) · [Результаты k6](#нагрузочное-тестирование) ·
[Grafana](docs/dashboard.png) · [Сработавший алерт](docs/alert.png) · [SLO](SLO.md)

В скринкасте показаны реальные запросы и ответы стенда, чтение через `rpk`,
выборка из логов по `trace_id`, счётчики Redis и интерфейсы Prometheus и Grafana.
Если GitHub не показывает проигрыватель, скачайте MP4 кнопкой **Download raw file**.

## Запуск с нуля

Нужны Python 3.11, Docker Compose v2 или новее и Linux или macOS. В Windows
можно запускать команды из WSL2. Используйте изолированный учебный стенд.
Инфраструктура работает в Compose, три процесса Python запускаются на хосте.
Внешние порты контейнеров привязаны к loopback. Python слушает все интерфейсы,
чтобы метрики и API были доступны из Compose. Не открывайте эти порты в интернет.

~~~bash
git clone --branch codex/final-project https://github.com/petermukh/backend-moderation-homework.git
cd backend-moderation-homework
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps yandex-pgmigrate==1.0.13
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
pgmigrate -d db -t latest info
python -m scripts.seed
python -c 'import json; print(json.load(open("load/items.json"))[0])'
~~~

Зависимости pgmigrate уже перечислены в `requirements.txt`. Отдельная установка
с `--no-deps` использует готовый драйвер `psycopg2-binary` и обходится без
компиляции второго драйвера с `pg_config`. Миграция V004 переименовывает
`items` в `advertisements` с сохранением данных и добавляет `outbox.trace_id`.
Для старых событий берётся `event_id`. При смене БД передайте pgmigrate
те же параметры подключения через `-c`, что и приложению через `DATABASE_URL`.

В трёх терминалах из корня проекта активируйте `source .venv/bin/activate`.
Для демонстрации задайте короткую задержку модели в API и воркере.

~~~bash
# 1. HTTP API
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 python -m main
~~~

~~~bash
# 2. Relay
python -m workers.outbox_relay
~~~

~~~bash
# 3. Воркер
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 python -m workers.moderation_worker
~~~

Откройте [Swagger UI](http://127.0.0.1:8000/docs) и
[Redpanda Console](http://127.0.0.1:8080). Для остановки нажмите Ctrl+C
в каждом терминале и выполните `docker compose down`. Именованные тома сохранятся.

## Проверка API

В четвёртом терминале активируйте окружение и выполните команды по порядку.
Идентификаторы читаются из свежей выборки и ответа API.

~~~bash
base=http://127.0.0.1:8000
item=$(python -c 'import json; print(json.load(open("load/items.json"))[0])')
curl -sS "$base/health/ready"
curl -sS -X POST "$base/predict" -H 'Content-Type: application/json' \
  -d '{"seller_id":1,"is_verified_seller":false,"item_id":2,"name":"Книга","description":"Книга в хорошем состоянии","category":3,"images_qty":0}'
curl -sS -X POST "$base/simple_predict?item_id=$item"
curl -sS -X POST "$base/simple_predict?item_id=$item"
response=$(curl -sS "$base/async_predict" -H 'Content-Type: application/json' \
  -H 'X-Trace-ID: demo-course' -d "{\"item_id\":$item}")
echo "$response"
task=$(echo "$response" | python -c 'import json,sys; print(json.load(sys.stdin)["task_id"])')
curl -sS "$base/moderation_result/$task"
~~~

Повторите последний GET после обработки. Затем проверьте инвалидацию.

~~~bash
curl -i -X POST "$base/close?item_id=$item"
curl -i "$base/moderation_result/$task"
curl -i -X POST "$base/simple_predict?item_id=$item"
~~~

| Метод | Что происходит | Ответ |
|---|---|---|
| POST /predict | Проверяет JSON без БД. Все семь полей из примера обязательны. ID и категория положительные, тексты непустые, число фото ≥ 0, признак верификации строго булев | 200 и JSON boolean |
| POST /simple_predict | Принимает только положительный item_id в query. При промахе ищет сохранённый ответ, затем получает объявление и продавца через JOIN | 200 и JSON boolean или 404 |
| POST /async_predict | Создаёт задачу и событие outbox в одной транзакции | 202, task_id и pending или 404 |
| GET /moderation_result/{task_id} | Читает pending, completed с is_violation или failed с error_message | 200 или 404 |
| POST /close | Закрывает объявление, очищает прогноз, связанные задачи и ключи Redis. Повтор безопасен | 204, неизвестный ID даёт 404 |

Неверные данные дают 400. Внутренняя ошибка модели даёт 500. Таймаут модели,
недоступность подключения к PostgreSQL и перегрузка дают 503. В последнем
случае сервер включает `Retry-After: 1`.

## Архитектура и гарантии

- `routes/` валидирует HTTP-ввод и формирует ответы. `services/` содержит
  правило модерации, запуск модели, работу с кэшем и создание задач.
  `repositories/` отвечает за SQL для пользователей, объявлений, задач и outbox.
  В `clients/` разделены PostgreSQL, Redis и Kafka. Схемы данных находятся в `schemas.py`.
- Сначала проверяется Redis, затем PostgreSQL. В кэш попадают оба булевых
  значения и только окончательные статусы задач. TTL 300 с покрывает повторные
  чтения в одной сессии и ограничивает время жизни неиспользуемых записей.
  При отказе Redis чтение и запись прогноза продолжаются через PostgreSQL.
  При сбое удаления ключей `/close` откатывает транзакцию и возвращает 503,
  иначе после закрытия из Redis можно было бы получить старый ответ.
- На время вычисления API и воркер освобождают соединение с БД. Перед записью
  снова проверяют состояние под блокировкой. Закрытое объявление не получает
  запоздалый результат. Два синхронных маршрута пишут аудит через FastAPI
  BackgroundTasks в `logs/predictions.jsonl`. Аварийный выход сразу после ответа
  может потерять запись аудита. Асинхронная задача уже сохранена до ответа 202.
- Relay выбирает пачку через `FOR UPDATE SKIP LOCKED`, отправляет сообщения
  в `moderation.requests` с ключом item_id и отмечает публикацию после ACK.
  Если процесс упадёт между ACK и коммитом БД, возможна повторная доставка.
- Воркер фиксирует обработанный event_id в `processed_events` и решение
  в одной транзакции, затем подтверждает offset + 1. При временной ошибке
  делает до трёх попыток с паузами 0,5 и 1 с плюс случайные 0–0,5 с.
  Постоянная ошибка или исчерпание попыток ведёт в `moderation.requests.dlq`.
  Если не удалось записать исход или отправить DLQ, offset остаётся неподтверждённым.
  Дубликаты в DLQ возможны при сбое после отправки до коммита.
- Для второго воркера используйте `WORKER_METRICS_PORT=8003 python -m workers.moderation_worker`.
  У группы `moderation-worker` три раздела. Проверка распределения и отставания
  выполняется через `docker compose exec redpanda rpk group describe moderation-worker`.
  Для постоянного сбора метрик второго процесса добавьте `host.docker.internal:8003`
  в список целей worker. SIGINT и SIGTERM прекращают получение новых сообщений,
  текущая обработка и подтверждение завершаются перед выходом.

## Сквозная трассировка

В демонстрации отправлен `POST /async_predict` с телом `{"item_id":3001}` и
заголовком `X-Trace-ID: demo-3c58b8ab157e`. Ответ 202 содержал
`{"task_id":1,"status":"pending"}`. Контекст запроса хранится в ContextVar.
Если заголовок отсутствует или некорректен, API генерирует новый ID.
Он возвращается в ответе, хранится в outbox и передаётся в заголовке
Kafka `trace_id`, включая DLQ. У записей вне запроса поле может быть null.

| Процесс | Запись из [JSON-логов](docs/trace.jsonl) |
|---|---|
| API | Queued task_id=1 event_id=216b539c-8db7-46ff-b30c-49c14b498721 |
| Relay | Published outbox_id=1 topic=moderation.requests partition=1 offset=0 |
| Воркер | Received topic=moderation.requests partition=1 offset=0 |
| Воркер | Completed task_id=1 event_id=216b539c-8db7-46ff-b30c-49c14b498721 is_violation=True |

[Запись из Redpanda](docs/event.json) прочитана командой ниже. В своём
запуске подставьте partition и offset из лога relay.

~~~bash
docker compose exec -T redpanda rpk topic consume moderation.requests -p 1 -o 0 -n 1
~~~

GET вернул `{"task_id":1,"status":"completed","is_violation":true,"error_message":null}`.
При повторном запросе счётчик hit вырос с 61 219 до 61 220, miss остался 1 102.

## Cron и тесты

~~~bash
python -m jobs.moderation_monitor
python -m jobs.cleanup
pytest -m "not integration"
pytest -m integration
~~~

Для периодического запуска замените путь в [примере crontab](jobs/crontab.example)
и добавьте обе строки через `crontab -e`. При нестандартной конфигурации
передайте переменные также в окружение cron. Каждые пять минут монитор пишет
в `logs/moderation_monitor.log` количество и возраст ожидающих задач,
неотправленные события, число ошибок за час и признак ожидания дольше 10 минут.
В 03:17 очистка удаляет опубликованные события и записи дедупликации старше
14 дней. Неопубликованные и недавно опубликованные события защищены.
`pg_try_advisory_xact_lock` разрешает один запуск на БД даже на разных хостах.
Период хранения следует выбирать длиннее окна возможной повторной доставки.

Юнит-тесты работают без инфраструктуры. Для интеграционных нужны PostgreSQL
и Redis. У тестов отдельные временные схемы и префиксы ключей. Kafka в pytest
заменена моками. На стенде пройдены 89 юнит-тестов и 38 интеграционных.
Отдельно проверена реальная Redpanda. При двух участниках группы одному
воркеру отправлен SIGTERM после получения события. Он завершил задачу №12
и вышел. Все 16 задач завершились, итоговый lag группы равен нулю.

## Настройки и мониторинг

| Переменная | По умолчанию | Назначение |
|---|---|---|
| DATABASE_URL | localhost:5435/hw | DSN PostgreSQL, учебная учётная запись из Compose |
| REDIS_URL | redis://127.0.0.1:6379/0 | Redis |
| REDIS_CACHE_PREFIX | moderation:predictions | Префикс ключей |
| KAFKA_BOOTSTRAP | localhost:9092 | Kafka API |
| MODEL_DELAY_MIN_S / MODEL_DELAY_MAX_S | 0.1 / 6 | Диапазон задержки в секундах |
| MODEL_FAILURE_RATE | 0 | Вероятность инъекции ошибки от 0 до 1 |
| MODEL_TIMEOUT_S | 3 | Таймаут попытки в секундах |
| MODEL_MAX_CONCURRENCY | 64 | Число мест asyncio.Semaphore на процесс |
| MODEL_QUEUE_TIMEOUT_S | 0.05 | Ожидание места до быстрого отказа |
| WORKER_METRICS_PORT / RELAY_METRICS_PORT | 8001 / 8002 | Порты метрик |
| EVENT_RETENTION_DAYS | 14 | Срок хранения событий |

С настройками по умолчанию возможны таймауты на новых объявлениях.
Пул API содержит до 10 соединений, время ожидания свободного места 500 мс.
Таймаут подключения и чтения Redis равен 150 мс. `/health/live` проверяет процесс.
`/health/ready` отвечает 503 при отказе БД и 200 с `degraded` при отказе Redis.
Для проверки на учебном стенде остановите Redis через `docker compose stop redis`,
повторите readiness и запрос с сохранённым прогнозом, затем запустите
`docker compose start redis`.

[Prometheus](http://localhost:9090/targets) раз в 5 секунд опрашивает
`/metrics` на портах 8000, 8001 и 8002. Запрос `up{job=~"api|worker|relay"}`
должен вернуть три единицы. В [Grafana](http://localhost:3000/d/moderation/moderation)
автоматически подключены источник и [дашборд](observability/grafana/provisioning/dashboards/json/moderation.json).
Проверьте частоту запросов, ошибки и задержки, cache hit ratio, загрузку пула,
`model_in_flight`, `model_rejected_total`, повторы, DLQ, возраст очереди и публикации relay.

## Нагрузочное тестирование

На том же стенде запустите один API с задержкой 50–300 мс по команде выше.
Создайте свежие 1000 ID один раз. Для повторных ступеней используйте тот же файл.
Очистка Redis сама по себе оставит результаты в PostgreSQL.

~~~bash
python -m scripts.seed
for rate in 100 100 400 900 1600 2500 100; do
  docker compose run --rm k6 run -q -e RATE="$rate" -e DURATION=15s /scripts/k6.js
  sleep 6
done
~~~

22 декабря 2026 года, macOS arm64, Docker в Colima (4 vCPU, 5 ГиБ), PostgreSQL 16,
Redis 7.4.12, k6 0.54.0. Сценарий `constant-arrival-rate` с равномерным
случайным выбором ID и максимумом 600 VU. На каждой ступени 15 с нагрузки,
между ними около 4–6 с. Ошибки модели отключены. Время в таблице дано
в миллисекундах по клиенту, доля попаданий рассчитана по разностям счётчиков
hit / (hit + miss) на границах прогонов. [Вывод k6 и изменения метрик](docs/load/).

| RATE и кэш | RPS факт | p50 | p95 | p99 | HTTP-ошибки | ≤400 мс | Пропуски k6 | Hit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100, холодный старт | 98,30 | 67,45 | 291,89 | 306,46 | 0% | 99,93% | 0 | 48% |
| 100, частично прогрет | 99,14 | 1,63 | 202,01 | 287,93 | 0% | 100% | 0 | 87,28% |
| 400 | 400,02 | 1,11 | 1,28 | 9,09 | 0% | 100% | 0 | 99,12% |
| 900 | 899,97 | 1,05 | 2,05 | 22,12 | 0% | 100% | 0 | 100% |
| 1600 | 1529,49 | 2,07 | 320,89 | 475,71 | 0% | 98,37% | 481 | 100% |
| 2500 | 946,84 | 600,92 | 827,76 | 1270 | 0% | 14,49% | 22 889 | 100% |
| 100, полностью прогрет | 100,04 | 1,75 | 2,43 | 2,89 | 0% | 100% | 0 | 100% |

**900 RPS** — максимальная проверенная ступень, где выполнены обе цели и
нет пропущенных итераций. Точный предел между 900 и 1600 не измерялся.
При одинаковом RATE=100 после полного прогрева p95 снизился с 291,89 до 2,43 мс.
Первый прогон включает повторы ID, поэтому даже на холодном старте есть попадания.

На 1600 RPS процесс API израсходовал 16,30 с CPU за примерно 15 с нагрузки,
все 23 520 запросов попали в Redis, ошибок кэша и отказов семафора не было.
Вероятное узкое место — обработка запросов одним процессом API, включая
сериализацию и запись логов. На 2500 RPS k6 достиг 600 VU. Пропущенные
итерации не попали в знаменатель HTTP-ошибок. На двух верхних ступенях
k6 штатно возвращает ненулевой код из-за нарушения порогов.

![Семь ступеней нагрузки и обработка асинхронной задачи](docs/dashboard.png)
![Перегрузка API при полностью прогретом кэше](docs/measured.png)

## SLO и алерт

[Цели и формулы PromQL](SLO.md) задают на 30 дней доступность ≥99,5%
и долю ответов за 400 мс ≥99%. При 200 RPS бюджеты равны 2 592 000
ошибок и 5 184 000 медленных ответов. [Правило](observability/prometheus/alerts.yml)
срабатывает при доле 5xx выше 7,2% одновременно за 5 минут и 1 час.

Для воспроизведения на стенде с короткой историей Prometheus запустите API
вместо обычного процесса, затем в другом терминале выполните две последние команды.

~~~bash
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 MODEL_FAILURE_RATE=0.35 python -m main
# Во втором терминале
python -m scripts.seed
docker compose run --rm k6 run -q -e RATE=15 -e DURATION=30s /scripts/k6.js
~~~

В эксперименте 125 из 451 запроса вернули ошибку (27,72% при округлении).
Повторные обращения к кэшу обходят модель. [Prometheus Alerts](http://localhost:9090/alerts)
показал `firing`. На свежем стенде Prometheus использует имеющиеся точки
в обоих окнах. После успешной нагрузки для превышения часового порога может
потребоваться более длинный эксперимент. Верните `MODEL_FAILURE_RATE=0`
и перезапустите API. Следы эксперимента на левом крае графиков объясняются
скользящими окнами и не входят в таблицу k6.

![SimplePredictErrorBudgetBurn в состоянии firing](docs/alert.png)

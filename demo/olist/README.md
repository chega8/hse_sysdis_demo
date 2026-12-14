# Olist — риск задержки доставки

Первый шаг демо проверяет целевую метку. Одна строка соответствует одному заказу. Для завершённой доставки сравниваем дни в исходных данных. Доставка в обещанный день получает метку `on_time`, позже — `late`. В `unknown` попадают заказы без подтверждённой доставки или одной из дат, в том числе отменённые. Для обучения классификатора опозданий берём только первые две группы. Фактическая дата и итоговый статус используются только для разметки.

Для ревью без скачивания выполните `python3 demo/olist/review_labels.py`. В [примере](orders_sample.csv) сохранены четыре исходных поля трёх заказов Olist под той же лицензией.

Для подсчёта по всему набору из корня проекта выполните команды ниже. Потребуются Python 3 и curl. Полный датасет остаётся в каталоге временных файлов.

```sh
curl -fL --retry 2 https://raw.githubusercontent.com/infobarbosa/dataset-olist/6e7f3d9b614655007f94dda9063ac3d5fb14fed9/data/olist_orders_dataset.csv.gz -o /tmp/olist_orders_dataset.csv.gz
python3 demo/olist/review_labels.py /tmp/olist_orders_dataset.csv.gz
```

Скрипт показывает первый заказ каждой группы в порядке строк исходного файла и считает все три группы. Проверенный результат для полной таблицы — 99 441 уникальный заказ, из них 89 936 в срок, 6 534 с опозданием и 2 971 без метки. Доля опозданий среди размеченных — 6,77%.

SHA-256 архива: `568f79f75ada2731fe7b0757d681da42dd7fdb96d450261e472f75fed5a86183`.

Автор данных — Olist. Используется сжатая копия таблицы заказов из публикации 2021-10-01. [Оригинал на Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) · [Зафиксированная копия](https://github.com/infobarbosa/dataset-olist/tree/6e7f3d9b614655007f94dda9063ac3d5fb14fed9) · [Лицензия данных CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/)

## Витрина в Dagster

Из корня проекта запустите `docker compose -f demo/ml/compose.yaml up -d --build dagster`. В [Dagster](http://127.0.0.1:8083/) выберите Jobs → delivery_dataset → Launchpad → Launch Run. Первый запуск скачивает и проверяет четыре архива Olist. Следующие используют том olistdata. Расписание запускает тот же job в начале каждого часа UTC.

Dagster рассчитывает семь признаков в памяти DuckDB и создаёт временный CSV с 10 000 строками в `/dagster/work/<run_id>/dataset.csv`. В логах publish_delivery_dataset видны поля, размеры классов до и после отбора и SHA-256 файла. Срезы для выбранных продавцов и дней покупки записываются в Redis без TTL. Шаг review_dataset сверяет все строки CSV с Redis, показывает пример и передаёт CSV тренеру. После регистрации кандидата временные файлы удаляет cleanup_training_files. При ошибке до регистрации они остаются для разбора.

Посмотреть один срез в ML-лаборатории:

```sh
docker compose -f demo/ml/compose.yaml exec redis redis-cli -n 1 GET delivery:v1:seller:8cbac7e12637ed9cffa18c7875207478:2018-02-22
```

Ключ содержит число завершённых и поздних доставок до начала указанного дня. [Контракт семи признаков](etl-design.md)

В Dagster откройте Assets → olist → delivery_dataset. В последнем событии Materialization доступны первые пять строк CSV, распределение классов, размер и SHA-256. Карточка seller_history показывает количество ключей, пример ключа и его JSON. Сообщения задач доступны в Runs → выбранный прогон → Events с уровнем INFO.

Для просмотра ключей выполните `docker compose -f demo/ml/compose.yaml up -d redisinsight`. Откройте [Redis Insight](http://127.0.0.1:5540/), выберите Olist → Browser и введите фильтр `delivery:v1:seller:*`. Подключение использует DB 1. Для просмотра кеша откройте подключение «Кеш scoring Olist» (DB 0): история продавцов — `delivery:v1:seller:*`, готовые прогнозы — `delivery:v1:score:*`. Во вьюере под RabbitMQ видны обе базы. В DB 0 срок жизни отсчитывается от записи, в DB 1 срез хранится постоянно. GET/с — статистика всего экземпляра Redis. Долю прогнозов из кеша и от MLServer показывает Grafana.


## Обучение и проверка

Job delivery_dataset обучает логистическую регрессию на 8 000 заказах до марта 2018 года. На 1 000 заказов марта–апреля строит precision–recall curve для опозданий и выбирает порог с максимальным F1. На 1 000 заказов с мая отдельно считает precision, recall и F1 для классов «в срок» и «опоздал». Классы не балансируются: метрики отражают естественную долю опозданий в выбранных периодах.

[Метрики проверки](http://127.0.0.1:8083/assets/olist/validation) и [манифест кандидата](http://127.0.0.1:8083/assets/olist/model_candidate) доступны в Dagster. Каждая версия хранится в `model_registry/olist/<версия>/`: `model.joblib` содержит масштабирование и классификатор, `manifest.json` — порядок признаков, выбранный порог, точки кривой и тестовые метрики, `pr_curve.svg` — график. При одинаковых данных, коде обучения, параметрах и версиях библиотек job использует зарегистрированную модель и повторно проверяет её. Для получения риска используется столбец класса 1 из predict_proba.

## Загрузка версии из реестра в MLServer

После очистки временных файлов шаг `deploy_model` выбирает последнюю зарегистрированную версию, проверяет SHA-256, вызывает API загрузки MLServer и проверяет готовность этой версии. Результат виден в [Dagster](http://127.0.0.1:8083/assets/olist/deployed_model). Тот же шаг выполняется при запуске по расписанию.

Для ручного отката выполните `docker compose -f demo/ml/compose.yaml exec -T mlserver python /app/deploy.py <версия>`. Следующий успешный запуск ETL снова выберет последнюю версию.

```bash
curl -fsS http://127.0.0.1:8084/v2/models/olist/infer -H 'Content-Type: application/json' -d '{
  "inputs": [{"name": "features", "datatype": "FP64", "shape": [1, 7], "data": [12, 1, 2, 150, 20, 10, 0.1]}],
  "outputs": [{"name": "predict_proba"}]
}'
```

Ответ содержит версию и две вероятности. Второе число — риск опоздания.

## Заказ и проверка отгрузки

Из корня проекта запустите Dagster по инструкции выше и выполните job `delivery_dataset`. Для этого сценария нужна версия модели с `decision_threshold` в manifest.json. Затем подключите обе реплики scoring к MLServer и Redis с историей продавцов.

```bash
docker compose -f system/compose.yaml build api
docker compose -f system/compose.yaml -f demo/viewer/compose.yaml -f demo/ml/orders.compose.yaml up -d --wait
```

При обновлении существующей БД один раз примените новый статус. В свежей БД он уже доступен.

```bash
docker compose -f system/compose.yaml exec -T db psql -v ON_ERROR_STOP=1 -U orders -d orders < system/db/002_delivery_status.sql
```

Пример заказа одного продавца с коротким сроком доставки. Для каждого нового заказа передавайте новый Idempotency-Key.

```bash
curl -fsS http://127.0.0.1:8000/orders -H 'Content-Type: application/json' -H 'Idempotency-Key: olist-shipment-review-1' -d '{
  "user_id": "olist-demo",
  "payload": {"delivery": {
    "seller_id": "8cbac7e12637ed9cffa18c7875207478", "purchased_at": "2018-02-22T12:00:00",
    "estimated_delivery_date": "2018-02-25", "seller_state": "SP", "customer_state": "RJ",
    "items": [{"price": 85, "freight_value": 10}, {"price": 85, "freight_value": 10}]
  }}
}'
```

Посмотрите решение в `GET /orders/<order_id>`. При риске от порога включительно worker сохраняет `check_shipment` и поручение для sender в одной транзакции. Провайдер подтверждает запрос на проверку отгрузки с идентификатором продавца. При меньшем риске заказ получает `approved`. Для второго примера измените обещанную дату на `2018-04-23`, штат покупателя на `SP` и ключ запроса.

Если для продавца на дату покупки нет опубликованного среза, scoring подставляет нули в два исторических признака и сохраняет `fallback_used=true` в prediction_log. При недоступности Redis или MLServer worker повторяет обработку.

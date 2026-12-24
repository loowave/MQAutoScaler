# MQAutoScaler — чекпойнт 4

## Что сдаём

- [PRO FastAPI](service-pro/README.md) — инференс, каталог экспериментов и сравнение стенда с эмулятором, авторизация JWT, PostgreSQL, Alembic и тесты.
- [BASE FastAPI](service/README.md) — исходный сервис инференса.
- [Эмулятор и профили нагрузки](simulator/PILOT.md), [датасеты](datasets/README.md).
- [Развёртывание реального стенда](stand/pilot/README.md).
- [Архив 24 реальных прогонов в формате mqsim](stand/results/pilot-handoff/metrics.zip), [сводная таблица](stand/results/pilot-handoff/runs.csv). В архиве сохранены Parquet из Prometheus, CSV, профили, настройки прогонов и итоговое сравнение с эмулятором.

## Запуск для проверки

```bash
cd service-pro
cp .env.example .env
# Укажите собственные POSTGRES_PASSWORD и JWT_SECRET в .env.
docker compose up --build
```

Swagger доступен на `http://localhost:8001/docs`. Миграции автоматически загружают 35 экспериментов (24 stand и 11 sim) и 101 пару сравниваемых рядов.

```bash
curl http://localhost:8001/info
curl 'http://localhost:8001/experiments?backend=stand&profile=steps-wide'
curl http://localhost:8001/experiments/misha-steps-wide-n3/metrics
curl 'http://localhost:8001/models/compare?role=validation&metric=mq:kafka_lag'
```

Проверки из каталога `service-pro` после установки `requirements-dev.txt`: `pytest`, `ruff check .`, `ruff format --check .`, `mypy`. Запуск новых экспериментов выполняется инструментами стенда; сервис предоставляется для работы с сохранёнными результатами.

## Результаты экспериментов

24 основных прогона (11 профилей, 4 повторных, 9 опытов с масштабированием). Все 1 601 266 отправленных событий записаны в PostgreSQL, итоговый lag во всех прогонах равен нулю.

| Профиль | Реплики | Пиковый lag, сообщений | Lag к концу заданного окна | Среднее сквозного p95, с |
|---|---:|---:|---:|---:|
| steps-wide | 1 | 31 107 | 26 523 | 255,47 |
| steps-wide | 2 | 8 704 | 0 | 35,39 |
| steps-wide | 3 | 300 | 0 | 1,07 |
| latency-ladder | 1 | 10 663 | 7 620 | 75,91 |
| latency-ladder | 2 | 99 | 0 | 0,87 |
| latency-ladder | 3 | 49 | 0 | 0,46 |

Во всех этих опытах Kafka использовала 6 партиций. Сквозной p95 усреднён по наблюдениям после прогрева; лаг к концу заданного окна в опытах с одной репликой исчез после дополнительного ожидания.

На шести проверочных профилях калибровка эмулятора снизила средний MAE HTTP p95 с 14,25 до 3,85 мс. Средний MAE Kafka lag остался 2 923 сообщения, сквозного p95 — 49,05 с. На реальных данных модель роста очереди за 60 секунд получила PR-AUC 0,522 против 0,565 у тренда lag за 15 секунд. Эти результаты определяют дальнейшую работу над эмулятором и прогнозированием.

## Вклад команды

Описание работы Дмитрия, Михаила и Ники приведено в [README PRO-сервиса](service-pro/README.md#вклад-участников-команды).

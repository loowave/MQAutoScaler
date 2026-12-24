# Пилот записи на одной ВМ

Путь события: `POST /events → ingest → Kafka (events-raw) → processor → PostgreSQL`.
В пилоте `processor` обогащает событие локальным значением `segment=pilot` и записывает результат.
Kafka подтверждает публикацию до ответа `202`. Обработчик фиксирует смещения после обработки пачки.
Повторная доставка того же ID не создаёт новую строку. Сообщения, исчерпавшие попытки обработки, учитываются счётчиком потерь.

## Запуск

Из каталога `stand`, с установленными Docker Compose и Python:

```bash
python3 -m venv .venv
.venv/bin/pip install -r tools/requirements.txt
.venv/bin/python pilot/run.py /path/to/profile.csv --run-id pilot-check-01 --docker 'sudo -n docker'
```

Профиль имеет заголовок `t_offset_s,publish`. Строки идут подряд с нулевой секунды.
Вторая колонка задаёт целое число POST за секунду, включая ноль. Генератор распределяет запросы
равномерно в пределах секунды и учитывает пропуски отдельно. Первый прогон можно сделать на 120 запросах:

```csv
t_offset_s,publish
0,20
1,20
2,40
3,40
```

У каждого `run_id` отдельный Compose-проект. По умолчанию после выгрузки его контейнеры и тома удаляются.
С `--keep-up` проект остаётся доступен для диагностики. Prometheus использует динамический порт на loopback ВМ.
Остальные сервисы доступны внутри сети Compose.

## Файлы прогона

| Файл | Содержимое |
|---|---|
| `profile.csv` | Исходный профиль, который можно передать эмулятору |
| `run.yaml` | Границы прогона UTC, шаг выгрузки, окно агрегации, конфигурация |
| `metrics.parquet` | Точки рядов, полученные через API Prometheus |
| `summary.json` | Счётчики нагрузки, сверка с PostgreSQL, потери и остаток lag |
| `load.json` | Первичный итог генератора |

Для сравнения используйте `t_offset_s` относительно старта подачи. В `metrics.parquet` также есть
`run_id`, `backend=stand`, `ts` (Unix-время), `metric`, `unit`, `value` и метки рядов.
Шаг экспорта — 5 с, окно скоростей, доступности и p95 — 30 с. Lag берётся снимком.
Доступность — доля ответов `202` среди завершённых попыток POST с учётом сетевых ошибок. Клиентский p95 учитывает все попытки.
Сквозной p95 считается для уникальных событий, записанных в PostgreSQL.
Отсутствующие значения остаются пустыми, а пропуски нагрузки считаются отдельно.

## Сравнение с эмулятором mqsim

Адаптер читает тот же профиль `t_offset_s,publish`. Он группирует соседние секунды
с одинаковой интенсивностью и проверяет, что эмулятор сгенерировал нужное число
событий в каждой секунде. Нужен исходный каталог `simulator/` из ветки `experiment_env`
и Python с установленными `mqsim` и `pyarrow`. Из каталога `stand`:

```bash
SIMULATOR=/path/to/experiment_env/simulator
(cd "$SIMULATOR" && uv sync --locked --no-dev && uv pip install --python .venv/bin/python pyarrow)
"$SIMULATOR/.venv/bin/python" pilot/simulate.py datasets/pilot-steps-02/profile.csv \
  --simulator "$SIMULATOR" --revision 3f4a315 --end-s 215 --out datasets/sim-steps-01
```

Без `--calibrate-rps` используются мощности примера коллеги. С `--calibrate-rps 103`
адаптер моделирует один фронт, принимающий пиковый поток, и один брокер,
отдающий консьюмерам не более 103 сообщений на секундный тик. Это приближение
пропускной способности обработки, измеренной на стенде.

Эмулятор выгружает подачу, приём Kafka и запись в PostgreSQL в среднем
за предыдущие 30 секунд с шагом 5 секунд. На первых точках отличаются условия
прогрева Prometheus и нулевое дополнение окна эмулятора. `queue_backlog` показывает
сообщения, ещё не выданные эмулятором брокера консьюмеру. В отличие от него,
Kafka lag на ВМ учитывает также выданные сообщения до подтверждения смещения.
Версия mqsim не моделирует завершение HTTP и индивидуальные задержки событий,
поэтому доступность и p95 из Prometheus остаются метриками реального прогона.

## Серия экспериментов на трёх ВМ

Для расширенного пилота используется один кластер k3s v1.34.13+k3s1.

| Нода | Роли | CPU | RAM (доступно ОС) | Диск |
|---|---|---:|---:|---:|
| `infra-cp-mon` | control plane, Prometheus, Grafana | 4 | 15 GiB | 50 ГБ |
| `db` | Kafka, PostgreSQL, их экспортёры | 8 | 15 GiB | 100 ГБ |
| `app-load` | фронт, обогащение, генератор нагрузки | 12 | 11 GiB | 50 ГБ |

У Kafka, PostgreSQL и Prometheus по 20 GiB PVC. В текущем пилоте они размещены на дисках ВМ через `stand-local`. Prometheus хранит до 15 GB или 14 дней. Доступ к Kubernetes API и портам узлов ограничен приватной сетью (скрипт `restrict-private-ports.sh` и соответствующий systemd unit).

После подготовки k3s, ролей, базовых объектов и импорта образов по [инструкции развёртывания](../docs/deployment.md) на infra применяем:

```bash
export KUBECONFIG="$HOME/.kube/config"
helm upgrade --install kps oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack \
  --version 93.1.0 -n monitoring --create-namespace \
  -f stand/manifests/monitoring/kube-prometheus-values.yaml \
  -f stand/pilot/kube-prometheus-values-pilot.yaml --wait
kubectl apply -k stand/manifests/overlays/pilot
kubectl apply -k stand/manifests/monitoring
kubectl apply -f stand/pilot/load-service.yaml
```

Образ `mqautoscaler/pilot-load:0.1.0` собирается из `stand/pilot/Dockerfile` и импортируется в containerd ноды `app-load`. Нужны также образ приложения и Python с `stand/tools/requirements.txt`, PyYAML.

Запуск на infra из корня репозитория, после проверки готовности всех сервисов:

```bash
mkdir -p datasets/runs
nohup bash stand/pilot/run_campaign.sh > datasets/runs/campaign.log 2>&1 < /dev/null &
nohup bash stand/pilot/analyze_campaign.sh > datasets/runs/analysis.log 2>&1 < /dev/null &
```

Последовательно выполняются контрольный прогон, 11 общих профилей нагрузки (5 fit и 6 validation), четыре повторных прогона и шесть опытов с масштабированием. В базовой конфигурации два обработчика по 500m CPU, фронт 1500m, Kafka 2 CPU и PostgreSQL 1 CPU. В опытах с масштабированием меняется число обработчиков (1, 2 или 4), включая изменение с 2 до 4 во время подачи. Каждый прогон имеет уникальные идентификаторы событий. После нагрузки дожидаемся разбора очереди и проверяем баланс событий.

Профили `datasets/profiles/*/profile.csv` содержат одну строку без заголовка на каждую секунду. Их метаданные содержат имена колонок, хеш и длительность дренирования. Экспорт Prometheus имеет шаг 5 секунд и сохраняет все правила `mq:*`, в том числе пустые значения при отсутствии наблюдений. Метрика записи в БД на стенде помечена вызывающим сервисом `enricher`, а в эмуляторе — хранилищем `postgres`. При сравнении нормализуется только эта метка для операций `write_result`.

Команды наблюдения и выгрузки на локальной машине:

```bash
ssh ubuntu@<infra> 'tail -f ~/mqautoscaler/datasets/runs/campaign.log'
bash stand/pilot/sync_campaign.sh ubuntu@<infra> datasets/runs
```

Неизменённый эмулятор можно прогнать отдельно из каталога `simulator`:

```bash
python -m mqsim suite ../datasets/suites/pilot-baseline.yaml
```

После завершения серии `analyze_campaign.sh` обучит базовую логистическую модель роста Kafka lag на горизонте 60 секунд, сравнит её с трендом lag и подберёт общие параметры эмулятора на fit-профилях. Validation-профили используются для проверки качества. Результаты сохраняются в `datasets/runs/analysis/` (параметры, MAE, RMSE, bias и предсказания модели). Данные масштабирования используются для оценки реакции системы на изменение числа реплик.

### Выгрузка для сравнения с эмулятором

После основной серии на infra выполните три недостающих опыта для матрицы `steps-wide` и `latency-ladder` с 1, 2 и 3 обработчиками. Передайте ревизию, с которой развёрнут стенд.

```bash
nohup bash stand/pilot/run_replica_handoff.sh <stand-commit> > datasets/runs/misha-handoff.log 2>&1 < /dev/null &
```

Скрипт собирает `datasets/runs/misha-handoff.zip` после завершения прогонов. Из корня локального репозитория скачайте результаты командой `bash stand/pilot/sync_campaign.sh ubuntu@<infra> datasets/runs misha-handoff`. Архив сохраняет исходные Parquet, а CSV для `mqsim` использует общую метку `service=postgres` для операций `write_result`. В `runs.csv` указаны число реплик, лаг, потери и среднее значение сквозного p95 после прогрева.

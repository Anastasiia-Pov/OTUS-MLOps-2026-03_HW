# Обнаружение мошеннических транзакций

Очистка, обучение и сравнение моделей выполняются в Yandex Data Processing под управлением Managed Airflow. API работает в Yandex Managed Service for Kubernetes. Выпуск получает модель из MLflow и контрольную выборку из Yandex Object Storage.

[Архитектура антифрод-проекта](docs/architecture.png)

## Что находится в проекте

| Каталог | Назначение |
|---|---|
| `dags/` | Airflow запускает очистку данных, обучение и проверку модели, а также эксперимент с потоком Kafka |
| `src/` | PySpark для очистки данных, обучения, сравнения и инференса, replay исторических событий и измерение отставания |
| `serving/` | FastAPI, экспорт модели, Dockerfile, тесты и проверка качества по CSV |
| `requirements/` | Зависимости Data Processing, Airflow, replay и тестов |
| `infra/` | Terraform для Object Storage, Managed Airflow, Kafka, PostgreSQL и MLflow |
| `infra-k8s/`, `k8s/` | Terraform для Managed Kubernetes и Container Registry, манифесты сервиса и права CI |
| `scripts/` | Сборка Python для Spark, публикация в Object Storage, первичная установка и выпуск в Kubernetes |
| [`.github/workflows/final-project.yml`](../.github/workflows/final-project.yml) | Workflow GitHub Actions для итогового проекта |

## Данные и цикл модели

| Набор | Где разместить | Для чего нужен |
|---|---|---|
| Необработанные Parquet | `s3://<bucket>/unprocessed/`, файлы или каталоги `*.parquet` | Еженедельная очистка |
| Пакет подготовленных Parquet | `s3://<bucket>/input_data/`, внутри каталоги `*.parquet/` с файлами `*.snappy.parquet` | Обучение и первичная оценка на разделении 80/20 |
| Отдельная размеченная выборка Parquet | `s3://<bucket>/validation_data/` с файлами `*.snappy.parquet` | Сравнение champion и challenger на одинаковых объектах |
| Отдельный размеченный CSV с признаками из `GET /model` и `tx_fraud` | S3 URL в `FINAL_EVALUATION_URI` | Контроль качества собранного API перед публикацией |

DAG `final_fraud_cleaning` ([`data_cleaning_pipeline.py`](dags/data_cleaning_pipeline.py)) запускается **раз в неделю, в воскресенье в 00:00 по Москве**. Он переносит правила очистки из `hw_05` и записывает результат в `s3://<bucket>/final-project/cleaned_data/`. Запуски обрабатывают новые наборы Parquet и пропускают наборы, для которых уже есть маркер `_SUCCESS`. Публикация очищенных данных в обучающий набор `input_data/` выполняется отдельно.

DAG `final_fraud_training` ([`training_pipeline.py`](dags/training_pipeline.py)) запускается **раз в неделю, в 00:00 по Москве в ночь с субботы на воскресенье**. Он обучает модель на временном кластере и удаляет кластер. При первом запуске модель становится начальным `champion`. Последующие запуски регистрируют `challenger`.

DAG `final_fraud_ab_test` ([`ab_test_pipeline.py`](dags/ab_test_pipeline.py)) запускается после успешного обучения и удаления кластера. Обучение ждёт результата сравнения. Проверка выполняется на отдельном временном кластере и публикует в MLflow отчёт парного bootstrap. Изменение алиаса по результатам проверки включается переменной Airflow `AB_TEST_AUTO_PROMOTE=true`. Если обнаружено преимущество новой модели, текущий `champion` сохраняется как `challenger`.

DAG `final_fraud_stream` ([`streaming_pipeline.py`](dags/streaming_pipeline.py)) запускается по запросу. Он фиксирует числовую версию `@champion` на время эксперимента, читает `transactions-input`, записывает предсказания в `predictions-output` и логирует показатели в MLflow. Сообщения могут повториться при повторной обработке, ключ результата соответствует `event_id`.

## Подготовка Yandex Cloud

1. На административной ВМ в Yandex Compute Cloud настройте Terraform и доступ к каталогу Yandex Cloud. Для `infra/` и `infra-k8s/` создайте свои `terraform.tfvars` по примерам. В `infra/` укажите идентификатор образа Ubuntu 22.04 или 24.04 для MLflow, SSH-ключи и разрешённые адреса администратора. Используйте отдельные состояния Terraform для двух конфигураций. Проверьте `terraform plan` перед созданием ресурсов.
2. Укажите бакет в Managed Airflow как источник кода. Импортируйте переменные из `infra/variables.json` в Airflow. Этот файл содержит секреты и исключён из Git. В интерфейсе Airflow создайте подключение `yc-sa` типа Yandex Cloud. В Extra поместите `{"extra__yandexcloud__service_account_json":"<строка DP_SA_JSON>"}`, сохранив JSON-экранирование. Для подключения Spark к Object Storage и MLflow используются значения из переменных Airflow.
3. Разместите выборки по указанным путям. Для Kafka подготовьте JKS с корневым сертификатом Yandex Cloud. Загрузите JKS в закрытый бакет и укажите `KAFKA_TRUSTSTORE_URI` формата `s3a://…` и `KAFKA_TRUSTSTORE_PASSWORD` в Airflow. Kafka-коннектор скачивается из Maven, поэтому кластеру нужен исходящий доступ. [Загрузка DAG в Managed Airflow](https://yandex.cloud/en/docs/managed-airflow/operations/upload-dags).
4. Запустите workflow с целью `airflow`. Он публикует код и Python-архив в `final-project/releases/<commit>-<run>-<attempt>/`, затем загружает четыре файла DAG и общий модуль в `dags/`. При обновлении старого развёртывания объект `dags/fraud_project.py` заменяется заглушкой, чтобы исключить повторные определения DAG. В Airflow проверьте импорт и включите `final_fraud_cleaning` и `final_fraud_training`. DAG сравнения запускается из DAG обучения. Первый успешный запуск обучения создаст `@champion`.
5. Replay и замер отставания запускаются с ВМ в Yandex Compute Cloud с доступом к приватным брокерам. Установите зависимости из `requirements/replay.txt` и настройте доступ к Object Storage. Для `python -m src.replay` укажите источник `s3://…` в `--input`. Для `python -m src.measure_lag` используйте URI `s3://…/offsets` в `--checkpoint-offsets`. Оба скрипта используют `KAFKA_PASSWORD` и PEM-сертификат в `--ca-file`. Имена брокеров и топиков доступны в Terraform outputs.

## Выпуск и развёртывание

CI на pull request и push в `main` проверяет API, импорт модели Spark из MLflow, replay, DAG и Terraform на тестовых данных. Перед облачным выпуском workflow проверяет предсказания собранного контейнера на контрольной выборке из Object Storage. Выпуск запускается через **Actions → Final project | Fraud detection → Run workflow** на ветке `main`.

| Цель | Действие |
|---|---|
| `ci-only` | Только проверки |
| `airflow` | Публикация DAG, скриптов и Spark-архива в Object Storage |
| `image` | Экспорт модели из MLflow, сборка, smoke-test и проверка качества, затем публикация образа |
| `deploy` | Выпуск образа и обновление уже установленного сервиса Kubernetes |
| `all` | Публикация Airflow и выпуск API. Kubernetes обновляется после успеха обеих веток |

Для выпуска можно передать числовую версию модели, иначе workflow разрешает `@champion` один раз и использует найденную версию. Вариант `all` требует уже существующего `@champion` или явной версии, поскольку публикация DAG не ждёт завершения обучения.

Настройте GitHub Environments и права доступа к ним.

| Environment | Переменные | Secrets |
|---|---|---|
| `final-airflow` | `FINAL_S3_BUCKET` | `S3_ACCESS_KEY`, `S3_SECRET_KEY` |
| `final-registry` | `FINAL_REGISTRY_ID`, `FINAL_EVALUATION_URI` | `MLFLOW_TRACKING_URI`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `YC_REGISTRY_SA_JSON`. При использовании аутентификации MLflow также `MLFLOW_TRACKING_USERNAME`, `MLFLOW_TRACKING_PASSWORD` |
| `final-kubernetes` | — | `KUBE_CONFIG` для `ci-deployer` с действующим токеном |

Публикация DAG, сборка выпуска и развёртывание выполняются на доверенном self-hosted GitHub Actions runner в Yandex Compute Cloud. Runner должен быть Linux/amd64, иметь Docker и сетевой доступ к приватному MLflow и API Kubernetes. Задайте метку `yandex-cloud` либо переопределите её переменной репозитория `FINAL_RELEASE_RUNNER`. Проверки pull request выполняются на GitHub-hosted runner без облачных учётных данных.

Порог для публикации образа соответствует `hw_09` — ROC-AUC ≥ 0,90, F1 ≥ 0,75, Recall ≥ 0,80 и Precision ≥ 0,70. Метрики считаются по ответам контейнера на размеченном CSV. Если хотя бы один порог не выполнен, образ не публикуется.

При первой установке выпустите образ целью `image`. Администратор кластера запускает на административной ВМ `bash scripts/bootstrap_k8s.sh cr.yandex/<registry>/fraud-api@sha256:<digest>` с проверенным контекстом Kubernetes. Затем он настраивает kubeconfig CI с учётной записью из `k8s/ci-rbac.yaml`. Для краткоживущего токена используйте `kubectl -n fraud-api create token ci-deployer` и настройте его обновление до следующих выпусков. При следующих выпусках CI обновляет точный digest образа, проверяет версию и предсказание через `kubectl port-forward` и возвращает предыдущий образ при ошибке. Kubernetes обновляет по одной реплике, поэтому для выпуска хватает трёх существующих узлов. Сервис `ClusterIP` доступен внутри кластера.

## Что предстоит реализовать

- Сбор метрик Kubernetes и работы модели в **Prometheus**, дашборды в **Grafana** и автоматические уведомления.
- **HPA от 4 до 6 реплик**. Уведомление администратору при шести репликах и нагрузке выше 80% на любой из них в течение пяти минут. Проверка алерта увеличением потока Kafka. [Задание OTUS hw_10](https://github.com/OtusTeam/MLOps/blob/main/hw_10/README.md).
- Сквозная проверка в Yandex Cloud и длительное нагрузочное испытание на целевых 400 транзакциях/с. Целевые Recall ≥ 0,98 и Precision ≥ 0,95 требуют отдельной оценки.
- Автоматический запуск выпуска API после принятия кандидата в Airflow, интеграция с источником реальных событий, сбор обратной связи и проверка дрейфа.

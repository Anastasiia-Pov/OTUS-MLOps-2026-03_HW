# Развертывание модели

**Домашнее задание №10**  
**Курс MLOps**  
**Образовательная платформа «Otus»**

## Цель работы

В данном домашнем задании Вы потренируетесь в развертывании модели в Kubernetes кластере и мониторинга метрик его работы. Вам предстоит развернуть модель в облачном Kubernetes кластере и настроить контроль метрик его состояния. Так же подготовить уведомления в случае нарушения режимов работы.

## Описание проекта

> Поздравляю! Ваша модель прошла тестирование и руководство приняло решение разворачивания ее в production среду. По результатам тестирования быстродействия было решено, что вполне достаточно развернуть 4 экземпляра модели.
> 
> Вас немного беспокоит вопрос, справится ли ваша модель в периоды пиковой нагрузки и не стоит ли увеличить то число до 6, но вы решили настроить политику развертывания таким образом, что модель будет автоматически масштабироваться до 6 экземпляров в случае пиковой нагрузки.
> 
> Вместе с тем вы понимаете, что конкуренты могут попробовать организовать DDoS атаку, чтобы скомпрометировать новый сервис и автоматическое масштабирование приведет с неоправданным тратам ресурсов за облачную инфраструктуру.

## Требования к масштабированию

### Автоматическое масштабирование

Из сказанного выше вытекает необходимость настройки незначительного масштабирования, которое покроет периоды пикового спроса и внедрение системы алертинга при дальнейшем росте нагрузки.

С помощью сервера Prometheus и Grafana вам нужно настроить мониторинг параметров работы Kubernetes кластера и уведомление системного администратора в случае превышения нагрузки на любом из 6 экземпляров модели выше 80%.

## Задания

Решение будет ожидаться в виде репозитория/ветки на GitHub, с terraform конфигурациями, k8s манифестами и другим необходимым кодом для запуска всей системы.

### Обязательные задания

1. **Настроить политику развертывания модели** в кластере Kubernetes от 4 до 6 экземпляров и развернуть модель.

2. **Настроить Apache AirFlow** на периодическое переобучение модели с фиксацией метрик в MLFlow. Для этого разверните AirFlow в кластере и подключите внешний git репозиторий с DAGами для него.

3. **Настроить сервер Prometheus** для мониторинга параметров кластера и качества работы вашей модели. Настройте отображение метрик в виде графиков с помощью Grafana.

4. **Настроить уведомление системного администратора** в случае разворачивания 6 экземпляров модели и превышении нагрузки на любой из них более 80% в течении 5 минут.

5. **Протестировать имитацию атаки** подняв сервис Apache Kafka из предыдущего задания и наращивания интенсивности потока событий до срабатывания алерта.

---

## Решение для Yandex Managed Service for Kubernetes

**Запуск из hw_10.** Единый корень Terraform — [infra](infra/). Внешний Git для DAG — ветка main репозитория Anastasiia-Pov/OTUS-MLOps-2026-03_HW, каталог hw_10/git-dags. Все команды ниже выполняются в Bash.

| Требование | Файлы и поведение |
|---|---|
| 4–6 экземпляров | [Deployment](k8s/deployment.yaml), [HPA](k8s/hpa.yaml). CPU target 60% от запроса 500m, возврат к минимуму после стабилизации 300 с. HPA управляет replicas. |
| Переобучение | [Airflow](k8s/airflow.yaml) с git-sync, [DAG](git-dags/hw10_training.py) в 03:00 UTC, [Spark](serving/retrain.py), [MLflow](k8s/mlflow.yaml) с PVC. |
| Наблюдаемость | [Prometheus и Alertmanager](monitoring/values.yaml), [ServiceMonitor и правила](monitoring/rules.yaml), [Grafana](monitoring/dashboard.yaml). |
| Telegram | При шести готовых и шести запрошенных репликах один и тот же готовый pod потребляет более 80% CPU request (400m) непрерывно 5 минут. Rate за минуту, оценка каждые 15 с. Уведомления о срабатывании и восстановлении. |
| Поток транзакций | [Kafka 3.9](load/kafka.yaml), [Job](load/job.yaml), [replay](serving/kafka_replay.py). Воспроизводится входной топик transactions-input из ДЗ 8 с тремя партициями на отдельном временном брокере KRaft внутри кластера. |

### 1. Подготовка на Mac

Понадобятся yc с выбранным каталогом, terraform >= 1.5, Docker Desktop с buildx, Python 3.11, Java 17, Helm 3 и kubectl, совместимый с версией кластера. Перед установкой Airflow опубликуйте git-dags/hw10_training.py в hw_10/git-dags на main. Для другого публичного репозитория замените --repo, --ref и при необходимости AIRFLOW__CORE__DAGS_FOLDER в k8s/airflow.yaml. Команды ниже рассчитаны на публичный GitHub. Для закрытого Git потребуются read-only credentials git-sync и аутентификация в проверке DAG.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r serving/requirements-test.txt
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export SPARK_LOCAL_IP=127.0.0.1
make test
```

Для установки нужны `data/train.csv` и `data/evaluation.csv` на машине, с которой запускается `make install`. Если они уже есть, пропустите генерацию. В чистом клоне без исходных данных выполните `make demo-data`. Команда создаёт две воспроизводимые синтетические выборки по 10 000 строк и отказывается перезаписывать любой из CSV. На этих данных можно проверить работу системы. Для оценки качества на реальных транзакциях используйте исходные данные.

После `terraform -chdir=infra init` при доступном в PATH `promtool` команда `make validate` запускает тесты Python, проверку правил Prometheus, синтаксиса Bash, форматирования и конфигурации Terraform. Она не применяет план.

Для пересборки из исходных каталогов data/input_data/2019-09-21.parquet и 2019-10-21.parquet выполните `python scripts/prepare_data.py`. Выборка без возвращения по 10 000 строк, seed 42. Признаки tx_amount, tx_time_seconds, tx_time_days и целевая tx_fraud. Дни 30–59 для обучения, 60–89 для проверки. CSV остаются вне Git, передаются через ConfigMap. Обновляйте обучение более свежими размеченными данными с сохранением временного разделения. Пока файлы постоянны, ежедневный запуск повторяет один эксперимент.

Для публикации из корня Git используйте явный список. Включайте только проверенные файлы. Подготовленные CSV содержат размеченные транзакции и остаются в локальном архиве.

```bash
git add hw_10/{README.md,Makefile,.dockerignore,.gitignore,infra,monitoring,load,git-dags,k8s}
git add hw_10/serving/{*.py,Dockerfile,requirements*.txt,tests,artifacts}
git add hw_10/scripts/{yc_hw10.sh,install_hw10.sh,publish_hw10.sh,replay_hw10.sh,deploy.sh,prepare_data.py,check_alert.py}
git add hw_10/src/replay.py hw_10/tests/{test_replay.py,test_hw10.py}
git diff --cached --stat
```

После проверки сделайте коммит и отправьте его в main, затем вернитесь в hw_10. Выполните `make check-dag`. Команда сравнивает опубликованный DAG с локальным файлом по адресу из `k8s/airflow.yaml`. При HTTP 404 проверьте доступность файла, ветку и путь в GitHub. Публикацию можно отложить до установки Airflow. Создание инфраструктуры через Terraform от GitHub не зависит.

### 2. Инфраструктура и образ

План создаёт отдельную сеть, сервисные аккаунты, приватный бакет Object Storage, реестр, мастер и три узла standard-v3 по 4 vCPU, 16 ГБ RAM и 64 ГБ SSD. Проверьте квоты, расходы и доступность имён. Значение admin_cidrs в примере замените IP машины, выполняющей kubectl, с маской /32. Для Cloud Shell учитывайте, что IP может меняться. Доступ к мастеру по TCP 443. Сервисы доступны внутри Kubernetes.

```bash
cp -n infra/terraform.tfvars.example infra/terraform.tfvars
# Проверьте cloud_id, folder_id и admin_cidrs в infra/terraform.tfvars
make yc-plan
# Проверьте перечень изменений и стоимость перед созданием ресурсов
make yc-apply
terraform -chdir=infra output
make publish
```

[Скрипт Yandex Cloud](scripts/yc_hw10.sh) получает IAM-токен из текущего профиля yc, если не заданы YC_TOKEN или YC_SERVICE_ACCOUNT_KEY_FILE. Для Terraform нужны права создавать сеть, сервисные аккаунты, назначать им роли, управлять Managed Kubernetes, Container Registry и Object Storage. Для публикации образа профиль yc должен иметь право загрузки в реестр.

`make yc-plan` выполняет init, validate и сохраняет план в `infra/tfplan.hw10`. После изменений переменных или инфраструктуры создайте план заново. `make yc-apply` сразу применяет сохранённый план без дополнительного запроса. Эта команда создаёт платные ресурсы.

Скопируйте напечатанную команду export IMAGE=... с уникальным тегом. Docker собирается под linux/amd64 без attestation для совместимости с реестром. Локальный state сохраняйте на Mac.

#### Object Storage

[infra/storage.tf](infra/storage.tf) создаёт пустой бакет в каталоге `folder_id`. При стандартном имени проекта префикс — `hw10-fraud-data-`. Terraform добавит уникальный суффикс. Для создания нужны права на создание и настройку бакетов в этом каталоге. Используется авторизация провайдера через IAM. Анонимное чтение объектов, списка и конфигурации отключено.

После применения плана получите имя и проверьте бакет:

```bash
export BUCKET_NAME="$(terraform -chdir=infra output -raw bucket_name)"
yc storage bucket get --name "$BUCKET_NAME"
```

Данные для обучения по-прежнему поступают из ConfigMap, артефакты MLflow хранятся на PVC. Загрузка файлов в бакет выполняется отдельно.

### 3. Kubernetes и Telegram

При наличии `infra/terraform.tfstate` команда подключения получает ID из Terraform и игнорирует старый `CLUSTER_ID`. В Cloud Shell без локального state перейдите в hw_10, задайте `export HW10_CLUSTER_ID='ID_НОВОГО_КЛАСТЕРА'` из вывода Terraform и выполните строку export IMAGE с Mac. Убедитесь, что адрес этой машины входит в admin_cidrs. На машине установки должны быть оба CSV.

```bash
export HW10_CONTEXT=yc-hw10-fraud
export KUBECONFIG="$PWD/.hw10-kubeconfig"
make yc-connect
helm version
```

Команда обновляет контекст в отдельном файле проекта, ожидает готовности узлов и выводит их список. В каждом новом терминале из hw_10 повторяйте оба export перед командами kubectl и Helm. Для установки нужны права администратора кластера. При отключённом metrics-server скрипт устанавливает его, если APIService отсутствует.

Если `yc-connect` получил контекст, но API отвечает тайм-аутом, проверьте `kubectl --request-timeout=10s get --raw=/version`. Сверьте внешний IPv4 с `admin_cidrs` и проверьте VPN и доступность TCP 443. При смене сети используйте адрес нового клиента с маской /32. Изменения группы безопасности применяйте через проверенный план Terraform. Повторно создавать кластер для обновления kubeconfig не нужно.

1. В Telegram создайте бота через @BotFather командой /newbot. Откройте чат бота и отправьте /start. Для группы добавьте бота и отправьте ему команду. Разрешите отправку сообщений.
2. Получите chat_id из message.chat.id. Следующий блок запрашивает токен без отображения и выводит только ID чатов. Для существующего бота с webhook используйте известный chat_id.

```bash
python3 - <<'PYCHAT'
from getpass import getpass
import json
from urllib.request import urlopen
token = getpass("Telegram bot token: ")
try:
    with urlopen(f"https://api.telegram.org/bot{token}/getUpdates", timeout=15) as result:
        print({item["message"]["chat"]["id"] for item in json.load(result)["result"] if "message" in item})
except OSError:
    print("Проверьте токен, доступ к Telegram и отсутствие webhook")
PYCHAT
```

3. Введите числовой ID, включая минус для группы. При первом запуске скрипт запросит токен и создаст Secret monitoring/hw10-notify. Для замены токена используйте ROTATE_TOKEN=1. В values.yaml ноль заменяется ID при установке.

```bash
export TELEGRAM_CHAT_ID='ЗАМЕНИТЬ'
# Проверьте публикацию DAG перед установкой Airflow
make check-dag
make install
kubectl -n fraud-api get pods,hpa,svc,pvc
kubectl -n monitoring get prometheusrule fraud
kubectl -n fraud-api logs deploy/airflow -c git-sync --tail=10
kubectl -n fraud-api exec deploy/airflow -c airflow -- airflow dags list
kubectl -n fraud-api exec deploy/airflow -c airflow -- airflow dags trigger hw10_daily_fraud
kubectl -n fraud-api logs deploy/trainer --tail=30
```

Установщик проверяет наличие hw10_daily_fraud через Airflow CLI. При ошибке он выводит лог git-sync и ошибки импорта. Проверьте ветку main и путь к DAG, затем повторите установку. Кандидат сохраняется как Spark PipelineModel в артефактах MLflow. Текущая модель обслуживает запросы независимо от переобучения. Метрики served и candidate рассчитываются на размеченных данных после каждого запуска. После перезапуска trainer повторите DAG для обновления gauges.

### 4. Интерфейсы и проверка

Запускайте каждый port-forward в своём терминале. В Cloud Shell используйте предпросмотр порта. Учётная запись Grafana — admin, пароль получите локально из Secret. Airflow standalone хранит пароль администратора в /state/standalone_admin_password.txt.

```bash
kubectl -n monitoring get secret obs-grafana -o jsonpath='{.data.admin-password}' | base64 -d
kubectl -n fraud-api exec deploy/airflow -c airflow -- cat /state/standalone_admin_password.txt
kubectl -n monitoring port-forward svc/obs-grafana 3000:80
kubectl -n monitoring port-forward svc/obs-kube-prometheus-stack-prometheus 9090:9090
kubectl -n fraud-api port-forward svc/mlflow 5000:5000
kubectl -n fraud-api port-forward deploy/airflow 8080:8080
kubectl -n fraud-api port-forward svc/fraud-api 8000:80
```

```bash
python3 serving/smoke_test.py --url http://127.0.0.1:8000
kubectl -n fraud-api top pods
kubectl -n fraud-api get hpa
```

Откройте Grafana → Dashboards → HW10 · Fraud API. В Prometheus проверьте Targets, выражения fraud:cpu_request_percent и fraud_quality, Alerts → FraudSixHot. В MLflow откройте эксперимент hw10-fraud. Для проверки логики алерта без облака установите promtool и выполните `python scripts/check_alert.py`.

### 5. Контролируемый тест Kafka

Запускайте только на собственном учебном стенде после проверки готовности четырёх реплик и наличия метрик CPU. В отдельном терминале ведите наблюдение за HPA.

```bash
kubectl -n fraud-api get hpa -w
```

```bash
make replay
```

Перед началом потока Job проверяет наличие CPU-метрик четырёх готовых реплик и отсутствие предыдущего FraudSixHot в состоянии pending или firing. В логах каждые 15 секунд видны число обработанных строк и загрузка по pod. Для активного алерта выводятся имя pod и время начала. После неудачного старта удалите Job по инструкции ниже и дождитесь стабилизации HPA.

Job передаёт размеченные примеры без целевой колонки через Kafka и вызывает только внутренний /predict. Параллелизм растёт от 1 до 8 с обратным давлением. Тест завершается при firing или по тайм-ауту 18 минут, Kubernetes ограничивает Job 20 минутами. При тайм-ауте проверьте метрики и события HPA. Для отчёта сохраните графики CPU и реплик, логи Job, запуск Airflow, метрики MLflow, состояние firing и сообщения Telegram. Фактический результат теста определяется на запущенном стенде.

Остановка и очистка перед повтором:

```bash
kubectl -n fraud-api delete job fraud-replay --ignore-not-found
kubectl delete -f load/kafka.yaml --ignore-not-found
```

### 6. Завершение работы

Если в бакете есть объекты, сохраните нужные данные и очистите бакет перед удалением инфраструктуры. Параметр `force_destroy = false` защищает содержимое бакета от автоматического удаления. Сначала сохраните артефакты и данные MLflow. Удаление namespace удалит PVC и историю стенда. После удаления релиза и namespace дождитесь освобождения дисков. Удалите только образы учебного реестра. На Mac из исходной папки с state проверьте план удаления перед применением.

```bash
helm uninstall obs -n monitoring
kubectl delete namespace fraud-api monitoring
export YC_TOKEN="$(yc iam create-token)"
terraform -chdir=infra plan -destroy -out=tfplan-destroy
terraform -chdir=infra apply tfplan-destroy
```

### Совместимость и локальные проверки

- Разделены окружения Airflow 2.10.5, приложения Python 3.11 / Spark 3.5.3 / Java 17 / MLflow 2.21.0 и старого Data Proc. Корневые requirements*.txt, Makefile.legacy, dags, src и вложенные workflows относятся к предыдущим заданиям. Для стенда используйте команды выше.
- Стенд использует Airflow standalone с SequentialExecutor и одноэкземплярный MLflow с SQLite на разных PVC. Kafka в тесте одноузловая и временная. Стенд рассчитан на учебный запуск.
- В `make test` входят тесты API, Spark, подготовки данных, согласованности HPA и мониторинга, проверки алерта перед запуском Kafka replay и работы с Parquet. В `make check-alert` проверяются превышение порога, ровно 80%, пять готовых или пять запрошенных реплик, неготовность pod, потеря готовности и смена перегруженного pod.
- При локальной проверке исходных CSV получены ROC-AUC 0,52353 у работающей модели и 0,48392 у кандидата. Precision, recall и F1 равны нулю. Независимость контрольного периода от обучения исходного артефакта не подтверждена. Результаты на синтетических данных с этими оценками сравнивать нельзя.
- Облачное масштабирование, синхронизацию Git, выполнение DAG по расписанию и доставку Telegram проверяйте после установки. Состояние firing в Prometheus подтверждает срабатывание правила. Доставку сообщения проверяйте в чате администратора.

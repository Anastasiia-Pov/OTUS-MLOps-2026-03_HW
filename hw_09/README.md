# ДЗ 9. Публикация и обновление fraud-api

Workflow `.github/workflows/hw09-serving.yml` запускает тесты REST и Spark на pull request в main. При push в main с изменениями ДЗ 9 или workflow он также собирает образ, проверяет предсказания внутри контейнера и публикует образ в Yandex Container Registry. Нужны секрет YC_REGISTRY_SA_JSON и переменная YC_REGISTRY_ID. Для локальной модели используется serving/artifacts/fraud-model.

## Условия выпуска

- В Settings → Secrets and variables → Actions → Variables задайте HW09_AUTO_DEPLOY=false. Обычная публикация продолжит работать без доступа к кластеру.
- Для пробного выпуска выберите Actions → HW09 model API → Run workflow → main и отметьте deploy. Запуск без галочки выполняет только тесты и публикацию.
- Для автоматического выпуска при push задайте HW09_AUTO_DEPLOY=true после успешной проверки.
- В обоих режимах выпуска перед docker push выполняется проверка качества кандидата. Если она падает, публикация и деплой блокируются. Метрики выводятся в Summary.

## Контрольная выборка

На Mac в корне репозитория подготовьте hw_09/serving/evaluation.csv (UTF-8, запятые) с заголовком

```csv
tx_amount,tx_time_seconds,tx_time_days,tx_fraud
```

Используйте независимую выборку с обоими классами (0 и 1) и тем же расчётом признаков, что при обучении. Для публикации в Git подходит только разрешённый к распространению обезличенный набор. CSV игнорируются, поэтому добавьте именно этот файл командой `git add -f hw_09/serving/evaluation.csv`. В Docker-образ он не включается.

Стартовые значения переменных GitHub приведены для примера. До включения автоматического выпуска оцените действующую модель на той же выборке и согласуйте пороги.

| Переменная | Минимум |
|---|---:|
| HW09_MIN_ROC_AUC | 0.90 |
| HW09_MIN_F1 | 0.75 |
| HW09_MIN_RECALL | 0.80 |
| HW09_MIN_PRECISION | 0.70 |

## Доступ к существующему Deployment

1. В Settings → Environments создайте hw09 и ограничьте ветки деплоя до main. В Settings → Actions → Runners подготовьте выделенный Linux runner с меткой hw09-deploy, Python 3 и kubectl. Для публичного репозитория используйте изолированный одноразовый runner с ограничением доступа к доверенному workflow. Постоянный runner с доступом в частную сеть опасен для недоверенных PR.
2. Обеспечьте доступ runner к публичному API мастера на TCP 443 и к LoadBalancer на TCP 80. Для статического исходящего IP добавьте его /32 в admin_cidrs в действующем каталоге Terraform на Mac с исходным state. Сначала проверьте terraform plan. Адрес Cloud Shell не определяет адрес runner.
3. В Cloud Shell в каталоге ~/hw09 проверьте контекст и выполните

```bash
kubectl -n fraud-api get deployment,service
kubectl apply -f k8s/ci-rbac.yaml
python3 scripts/create_ci_kubeconfig.py
kubectl --kubeconfig ci-kubeconfig.yaml -n fraud-api auth can-i patch deployments.apps
```

4. При ответе yes перенесите полное содержимое ci-kubeconfig.yaml в Environment secret KUBE_CONFIG окружения hw09 через защищённый канал. Файл содержит долгоживущий токен. Исключите его из Git и логов. Для отзыва удалите Secret ci-deployer-token в namespace fraud-api. Повторный запуск скрипта требует нового имени файла через --output.
5. Запустите пробный выпуск. В Cloud Shell проверьте

```bash
kubectl -n fraud-api rollout status deployment/fraud-api
kubectl -n fraud-api get deployment fraud-api -o jsonpath='{.spec.template.spec.containers[0].image}{"\\n"}'
kubectl -n fraud-api get pods -o wide
```

Сравните digest с Published image в Summary. Для первого развёртывания используйте scripts/deploy.sh. Автоматический выпуск обновляет только образ контейнера api в уже существующем Deployment.

## Откат

Скрипт scripts/release.py проверяет доступность старого сервиса, запоминает ссылку на его образ и обновляет её на опубликованный digest. После rollout он проверяет публичные /health/live, /health/ready, /model, /predict и версию модели. После ошибки rollout или трёх неудачных проверок скрипт восстанавливает старую ссылку, если в Deployment всё ещё стоит кандидат. Затем проверяет восстановление и завершает job с ошибкой. Храните предыдущие образы и не перезаписывайте их теги.

При отмене job, потере runner или доступа к Kubernetes откат может не выполниться. В Cloud Shell проверьте историю через `kubectl -n fraud-api rollout history deployment/fraud-api` и при необходимости верните проверенную ревизию через `kubectl -n fraud-api rollout undo deployment/fraud-api --to-revision=N`, заменив N её номером.

### Проверка модели local-3f8c6685441e на примере Parquet

Для предварительной оценки взяты 10 000 строк из 46 994 432 в data/input_data/2019-10-21.parquet. Файлы отсортированы по имени, позиции выбраны без возвращения через numpy.random.default_rng(42).choice(46994432, 10000, replace=False). Дни 60–89, положительных меток 641. Независимость от обучения требует сверки с журналом исходного запуска. Это ретроспективная проверка.

Локальный SparkPredictor предсказал класс 0 для всех строк. ROC-AUC 0.52353, recall и F1 равны 0. Precision при отсутствии положительных прогнозов принят за 0. Пороговые условия выпуска не выполнены.

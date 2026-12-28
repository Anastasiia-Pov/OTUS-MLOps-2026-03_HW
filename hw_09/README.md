# Обновление модели

### Обязательные задания

1. **Написать REST API** для вашей модели для ее взаимодействия с внешними сервисами.
<img src=https://github.com/Anastasiia-Pov/OTUS-MLOps-2026-03_HW/blob/main/hw_09/screenshots/api_model_info.png width=1080 />

<img src=https://github.com/Anastasiia-Pov/OTUS-MLOps-2026-03_HW/blob/main/hw_09/screenshots/api_model_test.png width=1080 />

2. **Настроить CI/CD пайплайн в GitHub Actions** с тестами вашей модели. В случае успешного прохождения тестов настройте CI/CD для автоматической сборки docker образа и его публикацией в registry.
<img src=https://github.com/Anastasiia-Pov/OTUS-MLOps-2026-03_HW/blob/main/hw_09/screenshots/github_actions.png width=1080 />

Реализован CI/CD-пайплайн, включающий:

- автоматическое тестирование REST API и Spark-модели;
- проверку сохранённой модели;
- сборку Docker-образа после успешного прохождения тестов;
- запуск контейнера и проверку предсказаний;
- расчёт метрик ROC-AUC, F1-score, Recall и Precision;
- автоматическую публикацию образа в Yandex Container Registry.

[Код CI/CD](../.github/workflows/hw09-serving.yml)

[Тесты модели](serving/tests/)

[Dockerfile](serving/Dockerfile)

[Результаты GitHub Actions](https://github.com/Anastasiia-Pov/OTUS-MLOps-2026-03_HW/actions)

3. **Создать k8s манифест** для запуска вашего сервиса (контейнера) на Kubernetes кластере.
[Код](https://github.com/Anastasiia-Pov/OTUS-MLOps-2026-03_HW/blob/main/hw_09/k8s)

4. **Создать в YC k8s кластер** из 3-х узлов.
<img src=https://github.com/Anastasiia-Pov/OTUS-MLOps-2026-03_HW/blob/main/hw_09/screenshots/kubernetes_with_3pods.png width=1080 />

5. **Запустить ваш сервис в k8s** и провести тестирование через публичный API.
<img src=https://github.com/Anastasiia-Pov/OTUS-MLOps-2026-03_HW/blob/main/hw_09/screenshots/kubernetes_api_model_results.png width=1080 />

### Дополнительные задания

6. **Добавить в CI/CD пайплайн** автоматический деплой в сервиса в k8s кластер.
На данном этапе реализовано
- Проверка качества модели.
- Автоматическое тестирование REST API.
- Сборка и публикация Docker-образа.
- Управляемый автоматический деплой.
- Проверка публичного API после деплоя.
- Автоматический откат при ошибке.

Модель не будет пропущена на деплой, если не будет соответствовать условиям 
|Variable|Value|
|---|---:|
|MIN_ROC_AUC|0.90|
|MIN_F1|0.75|
|MIN_RECALL|0.80|
|MIN_PRECISION|0.70|

<img src=https://github.com/Anastasiia-Pov/OTUS-MLOps-2026-03_HW/blob/main/hw_09/screenshots/model_falied.png width=1080 />
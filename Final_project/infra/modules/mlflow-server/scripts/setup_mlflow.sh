#!/bin/bash

set -e

function log() {
    echo "[$(date +'%Y-%m-%d %H:%M:%S')]: $1"
}

path_to_user="/home/ubuntu"
path_to_venv="$path_to_user/venv"

# SSH may be ready while cloud-init and automatic updates still hold APT locks.
if command -v cloud-init >/dev/null; then
    sudo cloud-init status --wait
fi

run_apt() {
    local output status
    for attempt in {1..31}; do
        if output=$(sudo env LC_ALL=C DEBIAN_FRONTEND=noninteractive apt-get "$@" 2>&1); then
            printf '%s\n' "$output"
            return 0
        else
            status=$?
        fi
        printf '%s\n' "$output" >&2
        if [[ $attempt == 31 || ! $output =~ (Could\ not\ get\ lock|Unable\ to\ (acquire|lock)) ]]; then
            return "$status"
        fi
        log "APT is busy; retrying in 10 seconds"
        sleep 10
    done
}

# Обновляем пакеты
log "Обновление пакетов"
run_apt update

# Устанавливаем необходимые пакеты
log "Установка необходимых пакетов"
# apt-daily/unattended-upgrades can continue after cloud-init has finished.
# Let APT wait for dpkg itself; never remove a live lock or kill its owner.
sudo env LC_ALL=C DEBIAN_FRONTEND=noninteractive \
    apt-get -o DPkg::Lock::Timeout=600 install -y python3-pip python3-venv

# Создаем виртуальное окружение для MLflow
log "Настройка виртуального окружения Python"
mkdir -p $path_to_venv
python3 -m venv $path_to_venv
$path_to_venv/bin/pip install --upgrade pip
# MLflow 2.21 imports a connection pool class removed in SQLAlchemy 2.1.
$path_to_venv/bin/pip install mlflow==2.21.0 'SQLAlchemy>=2.0,<2.1' psycopg2-binary==2.9.10 boto3==1.37.16

# Загружаем сертификаты для подключения к PostgreSQL
log "Загрузка сертификатов PostgreSQL"
mkdir -p $path_to_user/.postgresql
wget "https://storage.yandexcloud.net/cloud-certs/CA.pem" \
    --output-document $path_to_user/.postgresql/root.crt
chmod 0600 $path_to_user/.postgresql/root.crt

# Копируем конфигурационный файл
log "Копирование конфигурационного файла"
cp $path_to_user/mlflow.conf $path_to_user/.mlflow.conf
chmod 600 "$path_to_user/.mlflow.conf"
rm "$path_to_user/mlflow.conf"

# Копируем systemd сервис для запуска от имени пользователя
log "Настройка пользовательского systemd сервиса"
sudo cp "$path_to_user/mlflow.service" /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable mlflow.service
sudo systemctl start mlflow.service

# Настраиваем systemd для запуска сервисов пользователя при загрузке системы
log "Настройка автозапуска пользовательских сервисов"
sudo loginctl enable-linger ubuntu

log "Установка MLflow завершена успешно" 

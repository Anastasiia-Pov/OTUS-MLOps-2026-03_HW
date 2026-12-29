SHELL := /bin/bash
PYTHON ?= python3
export SPARK_LOCAL_IP ?= 127.0.0.1

.PHONY: help demo-data test check-alert validate publish install replay
help:
	@echo 'Local: make demo-data | test | check-alert | validate'
	@echo 'Cloud: make check-dag | yc-plan | yc-apply | publish | yc-connect | install | replay (see README for variables)'

demo-data:
	$(PYTHON) scripts/prepare_data.py --synthetic

test:
	$(PYTHON) -m pytest serving/tests tests -q

check-alert:
	$(PYTHON) scripts/check_alert.py

validate: test check-alert
	@for file in scripts/*hw10.sh scripts/deploy.sh; do bash -n "$$file" || exit 1; done
	terraform -chdir=infra fmt -check
	terraform -chdir=infra validate

publish:
	bash scripts/publish_hw10.sh

install:
	bash scripts/install_hw10.sh

replay:
	bash scripts/replay_hw10.sh

.PHONY: check-dag yc-plan yc-apply yc-connect
check-dag:
	bash scripts/yc_hw10.sh check-dag

yc-plan yc-apply yc-connect:
	bash scripts/yc_hw10.sh $(@:yc-%=%)

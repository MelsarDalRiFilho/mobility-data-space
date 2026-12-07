PYTHON ?= python3
VENV ?= .venv
VENV_PYTHON := $(VENV)/bin/python

.PHONY: lab01-setup lab01-check lab01-test lab01-identity

lab01-setup:
	$(PYTHON) -m venv "$(VENV)"
	"$(VENV_PYTHON)" -m pip --no-cache-dir check

lab01-check:
	bash infra/cli/lab01.sh check
	"$(VENV_PYTHON)" -c 'import sys; assert sys.prefix != sys.base_prefix; print(sys.version.split()[0], sys.prefix)'
	"$(VENV_PYTHON)" -m pip --no-cache-dir check

lab01-test:
	bash -n infra/cli/lab01.sh
	"$(VENV_PYTHON)" -m unittest discover -s tests -p 'test_lab01.py' -v

lab01-identity:
	bash infra/cli/lab01.sh identity

.PHONY: lab02-setup lab02-test

lab02-setup: lab01-setup
	"$(VENV_PYTHON)" -m pip --no-cache-dir install -r requirements.txt
	"$(VENV_PYTHON)" -m pip --no-cache-dir check

lab02-test:
	PYTHONPATH=simulator/src "$(VENV_PYTHON)" -m pytest simulator/tests

.PHONY: lab03-setup lab03-test

lab03-setup: lab02-setup
	"$(VENV_PYTHON)" -m pip --no-cache-dir install -r simulator/requirements-iot.txt
	"$(VENV_PYTHON)" -m pip --no-cache-dir check

lab03-test:
	bash -n infra/cli/lab03.sh
	PYTHONPATH=simulator/src "$(VENV_PYTHON)" -m pytest tests/test_lab03_mqtt.py tests/test_lab03.py

.PHONY: lab04-setup lab04-test

lab04-setup: lab03-setup

lab04-test:
	PYTHONPATH=simulator/src "$(VENV_PYTHON)" -m pytest tests/test_lab04.py

.PHONY: lab05-setup lab05-test

lab05-setup: lab02-setup

lab05-test:
	"$(VENV_PYTHON)" -m pytest tests/test_lab05.py

.PHONY: lab06-setup lab06-test

lab06-setup: lab05-setup

lab06-test:
	"$(VENV_PYTHON)" -m pytest tests/test_lab06.py

.PHONY: lab07-setup lab07-test

lab07-setup: lab06-setup

lab07-test:
	"$(VENV_PYTHON)" -m pytest tests/test_lab07.py

.PHONY: lab08-setup lab08-test

lab08-setup: lab07-setup
	"$(VENV_PYTHON)" -m pip --no-cache-dir install pyspark==3.5.4
	"$(VENV_PYTHON)" -m pip --no-cache-dir check

lab08-test:
	SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$(abspath $(VENV_PYTHON))" PYTHONPATH=simulator/src "$(VENV_PYTHON)" -m pytest tests/test_lab08.py

.PHONY: lab09-setup lab09-test

lab09-setup: lab08-setup

lab09-test:
	SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$(abspath $(VENV_PYTHON))" PYTHONPATH=simulator/src "$(VENV_PYTHON)" -m pytest tests/test_lab09.py

.PHONY: lab10-setup lab10-test

lab10-setup: lab09-setup

lab10-test:
	SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$(abspath $(VENV_PYTHON))" PYTHONPATH=simulator/src "$(VENV_PYTHON)" -m pytest tests/test_lab10.py

.PHONY: lab11-setup lab11-test

lab11-setup: lab07-setup

lab11-test:
	"$(VENV_PYTHON)" -m pytest tests/test_lab11.py

.PHONY: lab12-setup lab12-test

lab12-setup: lab10-setup lab03-setup
	"$(VENV_PYTHON)" -m pip --no-cache-dir install -r infra/observability/requirements-test.txt
	"$(VENV_PYTHON)" -m pip --no-cache-dir check

lab12-test:
	PYTHONPATH=simulator/src "$(VENV_PYTHON)" -m pytest tests/test_lab12.py

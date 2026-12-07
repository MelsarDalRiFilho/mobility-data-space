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

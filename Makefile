.PHONY: sync test check migrate build

PYTHON ?= 3.13

sync:
	uv sync --all-packages --python $(PYTHON)

test:
	uv run --python $(PYTHON) pytest -v

check:
	uv run --python $(PYTHON) python -c 'import glob, json, os, py_compile, yaml; [py_compile.compile(os.path.join(dp, fn), doraise=True) for dp, _, fns in os.walk(".") if ".venv" not in dp and ".git" not in dp for fn in fns if fn.endswith(".py")]; [json.load(open(p, encoding="utf-8")) for p in glob.glob("deploy/**/*.json", recursive=True)]; [yaml.safe_load(open(p, encoding="utf-8")) for p in glob.glob("deploy/**/*.yml", recursive=True)]; print("All checks passed.")'

migrate:
	uv run --all-packages --python $(PYTHON) alembic -c migrations/mysql/alembic.ini upgrade head

build:
	docker build -f deploy/docker/Dockerfile.python -t xunzhou-python:$$(git rev-parse --short HEAD) .

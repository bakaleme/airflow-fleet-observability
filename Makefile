# Airflow + Maple local platform
#
SHELL := /bin/bash
# Use the active Docker context by default. On the bundled Kiri demo host,
# select Kiri automatically when its socket exists; override DOCKER_HOST to
# point at another engine.
ifeq ($(origin DOCKER_HOST),undefined)
  ifneq ($(shell test -S /run/kiri/docker.sock 2>/dev/null && echo yes),)
    DOCKER_HOST := unix:///run/kiri/docker.sock
  endif
endif
export DOCKER_HOST

ENV ?= all
DAG ?=
CONF ?=
FLEET_ARGS ?=
DOWN_ARGS ?=
MAPLE_DOWN_ARGS ?=
SERVICE ?= scheduler
LOGS_ENV ?= team-a

IMAGE ?= airflow-maple:3.4.1

.PHONY: help maple-up maple-down build up down trigger fleet verify media kiri-check logs setup doctor check-connection check check-unit check-compile check-shell check-compose check-lint check-types check-versions

help:
	@echo "Targets:"
	@echo "  make maple-up                  start the Maple stack (compose/maple)"
	@echo "  make maple-down [MAPLE_DOWN_ARGS=--volumes] stop the Maple stack"
	@echo "  make build                     build $(IMAGE) (kiri/docker build; podman fallback)"
	@echo "  make up [ENV=all|<team>]      (teams: deployments/teams.yaml)"
	@echo "  make down [ENV=...] [DOWN_ARGS=--volumes]"
	@echo "  make trigger ENV=<team|all> DAG=<dag_id> [CONF='{...}']"
	@echo "  make fleet [ENV=all|<name>] [FLEET_ARGS=--json]"
	@echo "  make verify                    full end-to-end verification (every team in deployments/teams.yaml)"
	@echo "  make media                     regenerate docs/media GIFs from media-src/"
	@echo "  make logs [LOGS_ENV=<team>] [SERVICE=scheduler]"
	@echo "  make kiri-check                run scripts/kiri-check.sh"
	@echo "  make setup                     prerequisite checks + .env scaffold (helpers/setup.sh)"
	@echo "  make doctor                    diagnose setup (helpers/doctor.sh)"
	@echo "  make check-connection          test Airflow API auth per deployment (helpers/check_connection.sh)"
	@echo "  make check                     unit tests + compile + shell + compose + lint + types + versions"

maple-up:
	bash scripts/maple-up.sh

maple-down:
	bash scripts/maple-down.sh $(MAPLE_DOWN_ARGS)

build:
	IMAGE=$(IMAGE) bash scripts/build-image.sh

up:
	bash scripts/airflow-up.sh "$(ENV)"

down:
	bash scripts/airflow-down.sh "$(ENV)" $(DOWN_ARGS)

trigger:
	bash scripts/airflow-trigger.sh "$(ENV)" "$(DAG)" '$(CONF)'

verify:
	bash scripts/verify-all.sh

fleet:
	python3 scripts/fleet_status.py "$(ENV)" $(FLEET_ARGS)

media:
	bash scripts/render-media.sh

logs:
	bash scripts/airflow-logs.sh "$(LOGS_ENV)" "$(SERVICE)"

kiri-check:
	bash scripts/kiri-check.sh

setup:
	bash helpers/setup.sh

doctor:
	bash helpers/doctor.sh

check-connection:
	bash helpers/check_connection.sh

# CI gate (.github/workflows/ci.yml runs `make check`).  No Docker daemon
# or real .env needed: tests are stdlib-only and every Compose stack is
# validated against .env.example placeholders. (The uvx fallback for
# lint/types needs network on first run.)
check: check-unit check-compile check-shell check-compose check-lint check-types check-versions

check-unit:
	python3 -m unittest discover -s tests -v

check-compile:
	python3 -m compileall -q dags scripts tests

check-shell:
	for f in scripts/*.sh helpers/*.sh; do bash -n "$$f" || exit 1; done

check-compose:
	docker compose --env-file .env.example -f compose/maple/compose.yaml config -q
	for f in deployments/team-*/compose.yaml; do \
		docker compose --env-file .env.example -f "$$f" config -q || exit 1; \
	done

check-lint:
	@if command -v uvx >/dev/null 2>&1; then \
		uvx ruff@0.17.7 check scripts dags tests; \
	elif command -v ruff >/dev/null 2>&1; then \
		ruff check scripts dags tests; \
	else \
		echo "ruff/uvx not installed; lint is required (install uv from https://astral.sh/uv)"; exit 1; \
	fi

# Type-check the two stdlib-only scripts (the DAG/helper code needs the
# Airflow/OpenTelemetry environment, which ty cannot resolve standalone).
check-types:
	@if command -v uvx >/dev/null 2>&1; then \
		uvx ty@1.4.0 check scripts/fleet_status.py scripts/verify_all.py; \
	elif command -v ty >/dev/null 2>&1; then \
		ty check scripts/fleet_status.py scripts/verify_all.py; \
	else \
		echo "ty/uvx not installed; type check is required (install uv from https://astral.sh/uv)"; exit 1; \
	fi

# Version-equality gate: the Airflow version is pinned in several places
# (the Dockerfile FROM tag, and the airflow-maple:<version> image tag here,
# in deployments/_common/compose.yaml, scripts/build-image.sh and
# scripts/airflow-up.sh), and the fframes version in the two media Cargo
# manifests.  The Dockerfile FROM line is the Airflow source of truth (a
# digest suffix, if pinned, is ignored); every other pin must match it.
check-versions:
	@fail() { printf 'check-versions: %s\n' "$$*" >&2; exit 1; }; \
	from_ref=$$(awk 'toupper($$1) == "FROM" { for (i = 2; i <= NF; i++) if ($$i !~ /^--/) { print $$i; exit } }' docker/airflow/Dockerfile); \
	[ -n "$$from_ref" ] || fail "could not parse a FROM line in docker/airflow/Dockerfile"; \
	from_ref=$${from_ref%%@*}; \
	from_tag=$${from_ref##*:}; \
	[ "$$from_tag" != "$$from_ref" ] || fail "docker/airflow/Dockerfile FROM ref '$$from_ref' has no tag; cannot pin Airflow version"; \
	airflow_version=$$(printf '%s' "$$from_tag" | sed -n 's/^\([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\).*/\1/p'); \
	[ -n "$$airflow_version" ] || fail "docker/airflow/Dockerfile FROM tag '$$from_tag' does not start with X.Y.Z"; \
	check_airflow_tag() { \
		_cv_file=$$1; \
		_cv_found=$$(grep -o 'airflow-maple:[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*' "$$_cv_file" || true); \
		[ -n "$$_cv_found" ] || fail "no airflow-maple:<version> found in $$_cv_file (expected :$$airflow_version from docker/airflow/Dockerfile FROM $$from_ref)"; \
		for _cv_tag in $$_cv_found; do \
			_cv_ver=$${_cv_tag##*:}; \
			[ "$$_cv_ver" = "$$airflow_version" ] || fail "$$_cv_file pins $$_cv_tag, expected airflow-maple:$$airflow_version (docker/airflow/Dockerfile FROM $$from_ref)"; \
		done; \
	}; \
	check_airflow_tag docker/airflow/Dockerfile; \
	check_airflow_tag Makefile; \
	check_airflow_tag deployments/_common/compose.yaml; \
	check_airflow_tag scripts/build-image.sh; \
	check_airflow_tag scripts/airflow-up.sh; \
	fframes_versions_for() { \
		grep 'fframes' "$$1" | grep -o '=[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*' | sed 's/^=//' || true; \
	}; \
	check_fframes_file() { \
		_cv_file=$$1; \
		_cv_versions=$$(fframes_versions_for "$$_cv_file"); \
		[ -n "$$_cv_versions" ] || fail "no fframes '=X.Y.Z' pins found in $$_cv_file"; \
		_cv_first=$$(printf '%s\n' "$$_cv_versions" | sed -n '1p'); \
		for _cv_ver in $$_cv_versions; do \
			[ "$$_cv_ver" = "$$_cv_first" ] || fail "$$_cv_file has inconsistent fframes pins (=$$_cv_ver, expected =$$_cv_first)"; \
		done; \
		fframes_first=$$_cv_first; \
	}; \
	check_fframes_file media-src/fframes/team-demo/Cargo.toml; \
	team_demo_version=$$fframes_first; \
	check_fframes_file media-src/fframes/fleet-cli/Cargo.toml; \
	fleet_cli_version=$$fframes_first; \
	[ "$$team_demo_version" = "$$fleet_cli_version" ] || fail "fframes version mismatch: media-src/fframes/team-demo/Cargo.toml pins =$$team_demo_version but media-src/fframes/fleet-cli/Cargo.toml pins =$$fleet_cli_version"; \
	printf 'check-versions: Airflow %s consistent (Dockerfile FROM %s); fframes %s consistent\n' "$$airflow_version" "$$from_ref" "$$team_demo_version"

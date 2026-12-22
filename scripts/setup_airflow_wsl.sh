#!/usr/bin/env bash
set -euo pipefail

export AIRFLOW_HOME="${HOME}/airflow-csharp-demo"
VENV_DIR="${AIRFLOW_HOME}/.venv"

echo "==> Installing Python venv & pip prerequisites..."
apt-get update -qq
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-venv python3-pip libicu-dev >/dev/null

mkdir -p "${AIRFLOW_HOME}"
if [ ! -d "${VENV_DIR}" ]; then
  echo "==> Creating Python virtualenv at ${VENV_DIR}..."
  python3 -m venv "${VENV_DIR}"
fi

source "${VENV_DIR}/bin/activate"
pip install --quiet --upgrade pip

AIRFLOW_VERSION="3.4.1"
PYTHON_VERSION="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

echo "==> Installing apache-airflow==${AIRFLOW_VERSION} (Python ${PYTHON_VERSION})..."
pip install --quiet "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"

echo "==> Airflow installed:"
airflow version

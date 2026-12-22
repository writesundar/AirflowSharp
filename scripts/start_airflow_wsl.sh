#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="/mnt/c/sundar/airflow"
export AIRFLOW_HOME="${HOME}/airflow-csharp-demo"
VENV_DIR="${AIRFLOW_HOME}/.venv"
BUNDLES_DIR="${AIRFLOW_HOME}/bundles"
CSHARP_DAGS_DIR="${AIRFLOW_HOME}/csharp-dags"

mkdir -p "${AIRFLOW_HOME}" "${BUNDLES_DIR}" "${CSHARP_DAGS_DIR}"

# Sync C# stub task handler bundle onto native Linux ext4
rm -rf "${BUNDLES_DIR:?}/"*
cp -a "${PROJECT_DIR}/bundles/." "${BUNDLES_DIR}/"
if [ -f "${BUNDLES_DIR}/csharp-tasks-app/csharp-tasks" ]; then
  chmod +x "${BUNDLES_DIR}/csharp-tasks-app/csharp-tasks"
fi

# Sync 100% pure C# native DAG bundle onto native Linux ext4 (zero Python files)
if [ -d "${PROJECT_DIR}/csharp-dags" ]; then
  rm -rf "${CSHARP_DAGS_DIR:?}/"*
  cp -a "${PROJECT_DIR}/csharp-dags/." "${CSHARP_DAGS_DIR}/"
  if [ -f "${CSHARP_DAGS_DIR}/csharp-native-dag-app/csharp-native-dag" ]; then
    chmod +x "${CSHARP_DAGS_DIR}/csharp-native-dag-app/csharp-native-dag"
  fi
fi

export AIRFLOW__CORE__LOAD_EXAMPLES="false"
export AIRFLOW__CORE__DAGS_FOLDER="${PROJECT_DIR}/dags"
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS="true"
export AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL="5"
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="[
  {
    \"name\": \"dags-folder\",
    \"classpath\": \"airflow.dag_processing.bundles.local.LocalDagBundle\",
    \"kwargs\": {\"path\": \"${PROJECT_DIR}/dags\"}
  },
  {
    \"name\": \"csharp-task-handlers\",
    \"classpath\": \"airflow.dag_processing.bundles.local.LocalDagBundle\",
    \"kwargs\": {\"path\": \"${BUNDLES_DIR}\"}
  },
  {
    \"name\": \"csharp-dags\",
    \"classpath\": \"airflow.dag_processing.bundles.local.LocalDagBundle\",
    \"kwargs\": {\"path\": \"${CSHARP_DAGS_DIR}\"}
  }
]"
export AIRFLOW__SDK__COORDINATORS="{
  \"csharp\": {
    \"classpath\": \"airflow.sdk.coordinators.executable.ExecutableCoordinator\",
    \"kwargs\": {
      \"task_handler_bundle_name\": \"csharp-task-handlers\",
      \"task_startup_timeout\": 15.0
    }
  }
}"
export AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{"csharp": "csharp"}'

source "${VENV_DIR}/bin/activate"
exec airflow standalone

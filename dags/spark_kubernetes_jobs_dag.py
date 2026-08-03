from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook
from kubernetes import config as k8s_config
from kubernetes.client.rest import ApiException


class InClusterSparkKubernetesOperator(SparkKubernetesOperator):
    """
    SparkKubernetesOperator.custom_obj_api (provider 10.17.1) builds an
    unconfigured CustomObjectsApi(), separate from the hook's in-cluster
    client, so it defaults to host=http://localhost and 404s. Loading the
    in-cluster config into the global default Configuration here (before
    execute()) makes that unconfigured client resolve correctly.
    """

    def pre_execute(self, context):
        k8s_config.load_incluster_config()
        super().pre_execute(context)

SPARK_NAMESPACE = "spark"
KUBERNETES_CONN_ID = "kubernetes_default"
SPARK_API_GROUP = "sparkoperator.k8s.io"
SPARK_API_VERSION = "v1beta2"

default_args = {
    "owner": "ApacheAirflow_on_Kubernetes",
    "start_date": datetime(2026, 8, 1),
    "catchup": False,
}

dag = DAG(
    "spark_kubernetes_jobs",
    default_args=default_args,
    schedule=None,
    tags=["spark", "spark-operator"],
)


def delete_spark_application(application_name, **context):
    hook = KubernetesHook(conn_id=KUBERNETES_CONN_ID)
    try:
        hook.custom_object_client.delete_namespaced_custom_object(
            group=SPARK_API_GROUP,
            version=SPARK_API_VERSION,
            namespace=SPARK_NAMESPACE,
            plural="sparkapplications",
            name=application_name,
        )
    except ApiException as e:
        if e.status != 404:
            raise


cleanup_simple_counter = PythonOperator(
    task_id="cleanup_simple_counter",
    python_callable=delete_spark_application,
    op_kwargs={"application_name": "simple-counter"},
    dag=dag,
)

submit_simple_counter = InClusterSparkKubernetesOperator(
    task_id="submit_simple_counter",
    namespace=SPARK_NAMESPACE,
    application_file="spark_manifests/spark-app-simple-counter.yaml",
    kubernetes_conn_id=KUBERNETES_CONN_ID,
    do_xcom_push=False,
    dag=dag,
)

cleanup_word_count = PythonOperator(
    task_id="cleanup_word_count",
    python_callable=delete_spark_application,
    op_kwargs={"application_name": "word-count"},
    dag=dag,
)

submit_word_count = InClusterSparkKubernetesOperator(
    task_id="submit_word_count",
    namespace=SPARK_NAMESPACE,
    application_file="spark_manifests/spark-app-word-count.yaml",
    kubernetes_conn_id=KUBERNETES_CONN_ID,
    do_xcom_push=False,
    dag=dag,
)

cleanup_simple_counter >> submit_simple_counter
cleanup_word_count >> submit_word_count

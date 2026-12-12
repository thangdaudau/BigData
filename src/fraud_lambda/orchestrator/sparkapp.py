"""Chạy job Spark bằng SparkApplication của Kubeflow Spark Operator (khi bộ điều phối chạy
trong cụm Kubernetes). Tên ConfigMap, Secret, ServiceAccount khớp với `kubernetes/apps/`."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from kubernetes import (  # pyright: ignore[reportMissingTypeStubs] -- thư viện không có type hint
    client,
    config,
)

GROUP = "sparkoperator.k8s.io"
VERSION = "v1beta2"
PLURAL = "sparkapplications"
SPARK_VERSION = "4.2.1"
# Nhãn đánh dấu SparkApplication do bộ điều phối tạo
LABEL = "fraud-lambda/launched-by"
# Tên ConfigMap cấu hình trong cụm (kubernetes/apps/orchestrator.yaml)
CONFIG_MAP = os.environ.get("CONFIG_MAP", "fraud-config")
MONGO_SECRET = "fraud-mongo-admin-fraud"
SPARK_SERVICE_ACCOUNT = "spark-operator-spark"
NAMESPACE_FILE = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
# Trạng thái kết thúc của SparkApplication → mã thoát
EXIT_CODES = {"COMPLETED": 0, "FAILED": 1, "SUBMISSION_FAILED": 1}


def application(name: str, script: Path, day: int, image: str) -> dict[str, Any]:
    """SparkApplication chạy `script --day day` bằng image `image`, chạy một lần."""
    pod: dict[str, Any] = {
        "envFrom": [{"configMapRef": {"name": CONFIG_MAP}}],
        "env": [
            {
                "name": "MONGO_URI",
                "valueFrom": {
                    "secretKeyRef": {"name": MONGO_SECRET, "key": "connectionString.standard"}
                },
            }
        ],
    }
    return {
        "apiVersion": f"{GROUP}/{VERSION}",
        "kind": "SparkApplication",
        "metadata": {"name": name, "labels": {LABEL: "orchestrator"}},
        "spec": {
            "type": "Python",
            "pythonVersion": "3",
            "mode": "cluster",
            "image": image,
            "imagePullPolicy": "IfNotPresent",
            "mainApplicationFile": f"local://{script.as_posix()}",
            "arguments": ["--day", str(day)],
            "sparkVersion": SPARK_VERSION,
            "restartPolicy": {"type": "Never"},
            # Spark Operator xóa SparkApplication (cùng Pod và log) 1 giờ sau khi kết thúc
            "timeToLiveSeconds": 3600,
            "driver": {
                "cores": 1,
                "coreRequest": "500m",
                "memory": "2g",
                "serviceAccount": SPARK_SERVICE_ACCOUNT,
                **pod,
            },
            "executor": {"instances": 2, "cores": 1, "memory": "2g", **pod},
        },
    }


class Cluster:
    """Tạo, theo dõi, xóa SparkApplication trong namespace của bộ điều phối."""

    def __init__(self) -> None:
        config.load_incluster_config()
        self.api: Any = client.CustomObjectsApi()
        self.namespace = NAMESPACE_FILE.read_text().strip()

    def _args(self) -> dict[str, str]:
        return {"group": GROUP, "version": VERSION, "namespace": self.namespace, "plural": PLURAL}

    def create(self, body: dict[str, Any]) -> None:
        self.api.create_namespaced_custom_object(body=body, **self._args())

    def state(self, name: str) -> str:
        obj: dict[str, Any] = self.api.get_namespaced_custom_object(name=name, **self._args())
        return str(obj.get("status", {}).get("applicationState", {}).get("state", ""))

    def delete_launched(self) -> None:
        """Xóa mọi SparkApplication bộ điều phối đã tạo (còn sót từ lần chạy trước)."""
        self.api.delete_collection_namespaced_custom_object(label_selector=LABEL, **self._args())


class SparkAppJob:
    """Một SparkApplication đang chạy; `poll` giống `subprocess.Popen.poll`."""

    def __init__(self, cluster: Cluster, name: str) -> None:
        self.cluster = cluster
        self.name = name

    def poll(self) -> int | None:
        return EXIT_CODES.get(self.cluster.state(self.name))

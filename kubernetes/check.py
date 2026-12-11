"""Kiểm tra manifest trong kubernetes/: đúng schema (kubeconform, kể cả CRD của Strimzi, MongoDB,
Spark Operator, Argo CD) và theo quy tắc của .kube-linter.yaml.

Chạy từ thư mục gốc dự án: `python kubernetes/check.py`. Thoát mã 1 nếu có lỗi.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

K8S_VERSION = "1.34.1"
CRD_SCHEMAS = (
    "https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/"
    "{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
)
# Thư mục chứa manifest viết sẵn; kubernetes/apps dựng bằng kustomize
PLAIN = [
    "kubernetes/kafka/*.yaml",
    "kubernetes/mongodb/*.yaml",
    "kubernetes/argocd/root.yaml",
    "kubernetes/argocd/apps/*.yaml",
]


def main() -> int:
    cache = Path.home() / ".cache" / "kubeconform"
    cache.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp)
        apps = subprocess.run(
            ["kubectl", "kustomize", "kubernetes/apps"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=True,
        )
        (out / "apps.yaml").write_text(apps.stdout, encoding="utf-8")
        for pattern in PLAIN:
            for f in sorted(Path().glob(pattern)):
                shutil.copy(f, out / "_".join(f.parts))
        conform = subprocess.run(
            [
                "kubeconform",
                "-strict",
                "-summary",
                "-kubernetes-version",
                K8S_VERSION,
                "-cache",
                str(cache),
                "-schema-location",
                "default",
                "-schema-location",
                CRD_SCHEMAS,
                str(out),
            ]
        )
        lint = subprocess.run(["kube-linter", "lint", "--config", ".kube-linter.yaml", str(out)])
    return 1 if conform.returncode or lint.returncode else 0


if __name__ == "__main__":
    sys.exit(main())

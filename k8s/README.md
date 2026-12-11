No custom Kubernetes manifest was needed: the pipeline runs inside the `vscode-pyspark` Onyxia service
(Spark in local mode inside the pod, resources `cpu: 4000m`, `memory: 4000Mi`), deployed from the Onyxia catalog.
The service configuration used is saved in `k8s/vscode-pyspark-values.yaml` (export it from Onyxia: service > "Copy the Helm values").

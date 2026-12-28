# Validation performed

- 29 pytest tests passed with Python 3.11, Java 17, and Spark 3.5.3 during this repair.
- Regression tests cover multiline Spark metadata, changed model contents,
  native-model import, the validation CLI, HTTP input validation, and actual
  Spark predictions using the supplied model.
- The damaged generated bundle was preserved as `serving/model-before-metadata-fix-20261227T172030Z`.
  A fresh bundle was generated from `serving/artifacts/fraud-model`; the model
  weights and version `local-3f8c6685441e` are unchanged.
- The new validation command checks every pipeline stage's metadata before Java
  starts, and verifies the recorded artifact checksum. Docker runs this check
  during its build.
- Both Linux/arm64 and Linux/amd64 Docker images built successfully. The image
  includes `procps`, which supplies Spark's `ps` command.
- The native ARM64 image is tagged `fraud-api:local` and was tested on this Mac.
  The amd64 image is retained as `fraud-api:yc-amd64`; its native runtime test
  remains a job for the amd64 GitHub Actions runner / YC environment.
- Container `fraud-api-local` is running on `127.0.0.1:8000`, as user 10001, with
  a read-only root filesystem and writable executable temporary filesystem.
- The container passed `serving/smoke_test.py`: liveness, readiness, feature
  metadata, model version, predictions, and rejection of invalid input.
- `/docs` and `/openapi.json` both returned HTTP 200.
- A two-row prediction batch returned the same probabilities as the original
  local model: 0.04943985984030784 and 0.05610483298373307.

The native model source, generated bundle, and container use the same artifact
SHA-256: `3f8c6685441ee86e67ae2ed74632177c8702e6ab7000a7d5170e8873bcb4af09`.

Earlier checks on unchanged infrastructure: Terraform formatting/validation,
Kubernetes YAML parsing, workflow actionlint, and shell syntax checks passed.
No registry publication, Terraform apply, or cloud deployment was performed.

Stop the local service with `docker stop fraud-api-local`.

FROM python:3.8.20-slim-bullseye AS build
COPY requirements/spark-jobs.txt /tmp/requirements.txt
RUN python -m pip install --no-cache-dir --disable-pip-version-check -r /tmp/requirements.txt \
    && python -m pip check
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
RUN mkdir -p /runtime/bin /runtime/lib /out \
    && cp /usr/local/bin/python3.8 /runtime/bin/ \
    && cp -a /usr/local/lib/libpython3.8.so* /usr/local/lib/python3.8 /runtime/lib/ \
    && printf '%s\n' '#!/bin/sh' 'set -eu' 'root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)' \
       'export PYTHONHOME="$root"' 'export LD_LIBRARY_PATH="$root/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"' \
       'exec "$root/bin/python3.8" "$@"' > /runtime/run-python \
    && chmod 755 /runtime/run-python \
    && tar -C /runtime -cf - . | gzip -1 > /out/spark-runtime.tar.gz

# Verify the wheel imports after moving the archive to a fresh directory.
RUN mkdir /relocated && tar -C /relocated -xzf /out/spark-runtime.tar.gz \
    && OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 /relocated/run-python -u -X faulthandler -c \
       'import ssl, boto3, numpy, pandas, pyarrow, sklearn, mlflow; assert mlflow.__version__ == "2.17.2"; print("Spark runtime imports OK")'

FROM scratch AS artifact
COPY --from=build /out/spark-runtime.tar.gz /

# Apache Airflow 3.4 image for the Maple demo stack.
#
# The base "regular" image already contains Airflow core plus the default
# provider set.  The providers this stack relies on (celery 4.0.1,
# postgres 7.1.2, fab 3.12.0) already ship in the base image at those
# versions; only the OTel logging instrumentation below is newly installed.
#
# Build from the repository root:
#   make build
#   # or directly:
#   kiri build -t airflow-maple:3.4.1 -f docker/airflow/Dockerfile docker/airflow
#
# The base image is digest-pinned (the tag stays for readability).  Keep the
# pinned version + digest aligned with constraints.txt in the base image,
# and regenerate requirements.txt (hash-pinned) whenever either changes --
# see the header of requirements.txt.
#
# The image runs as the unprivileged "airflow" user (UID 50000), as required by
# the upstream image and by the Compose stacks in deployments/.
FROM apache/airflow:3.4.1-python3.12@sha256:b988b8debfe3aa993395fb5d276547e50c0e4dd38f53ecac457cb38586b8e3e7

COPY requirements.txt /home/airflow/requirements.txt

USER airflow

# Hash-pinned install (--require-hashes): every wheel/sdist downloaded here
# must match a sha256 in requirements.txt, whose versions were resolved
# against the base image's constraints.txt at generation time.  Airflow
# core is already installed by the base image, so it is deliberately not
# reinstalled here.
RUN pip install --no-cache-dir \
        --require-hashes \
        -r "${HOME}/requirements.txt"

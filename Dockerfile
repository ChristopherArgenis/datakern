# datakern compute worker image.
#
# Runs one task of the directory protocol (datakern.deploy.worker): the host
# mounts a task directory at /task. Bake your pipeline modules into a derived
# image and use ContainerTarget(image=..., mount_code=False,
# allowed_modules=[...]) so no host code is mounted at all.
#
#   docker build -t datakern-worker .
#
# The worker needs only the standard library: no pip install, nothing
# downloaded at build time. The base image is pinned by digest for
# reproducibility; bump it deliberately.
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ENV PYTHONPATH=/opt/datakern/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONHASHSEED=0 \
    PYTHONUNBUFFERED=1

COPY --chown=root:root --chmod=a+rX,go-w src/datakern /opt/datakern/src/datakern

# Unprivileged user; ContainerTarget additionally runs with a read-only root
# filesystem, no network, no capabilities and no-new-privileges.
USER 65534:65534
WORKDIR /task

# A plain CMD (no ENTRYPOINT) so ContainerTarget can pass its own command.
CMD ["python", "-m", "datakern.deploy.worker", "/task"]

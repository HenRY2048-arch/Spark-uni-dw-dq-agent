FROM cubejs/cube:v1.8.34@sha256:54c6917003db3f43a943f5d9b54525d00c64e0d21838ee84e19355c2799026b3

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY preinstall_extensions.js /tmp/preinstall_extensions.js
RUN node /tmp/preinstall_extensions.js \
    && rm /tmp/preinstall_extensions.js


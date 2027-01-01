# The two stock S3 clients the Alpha S3 gate runs (#512): aws-cli v2 and boto3, both pinned,
# so a run never depends on what the host has installed and two runs use the same clients.
# Built and run by `cargo xtask s3-client-conformance`; see deploy/README.md.
#
# Pins, all three moved by hand and together with a run of the gate:
#   - the base image, by digest (python:3.13-slim-bookworm);
#   - aws-cli v2, by version and by the SHA-256 of AWS's installer for each architecture.
#     AWS publishes a PGP signature per installer, not a checksum: verify the new zip against
#     the "AWS CLI Team" key (fingerprint FB5D B77F D5C1 18B8 0511 ADA8 A631 0ACC 4672 475C)
#     before recording its hash here;
#   - boto3 and everything it pulls in, by requirements.txt (`--require-hashes`).
FROM python@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7

ARG AWSCLI_VERSION=2.44.8
ENV AWSCLI_SHA256_x86_64=26bcf80dd4a42ea441b4d0e6a993bc517814e4aa2af56d9b943996148cbeae32 \
    AWSCLI_SHA256_aarch64=6310548fa94e90bfa2a789495d841076a5997ae484ede67dca89c7e649a8e348

COPY install_awscli.py /opt/conformance/install_awscli.py
RUN python /opt/conformance/install_awscli.py "$AWSCLI_VERSION" /tmp/awscli \
    && /tmp/awscli/aws/install \
    && rm -rf /tmp/awscli \
    && aws --version

COPY requirements.txt /opt/conformance/requirements.txt
RUN pip install --no-cache-dir --no-deps --require-hashes -r /opt/conformance/requirements.txt

COPY matrix.py /opt/conformance/matrix.py

# No credentials are baked in: the runner passes the stack's test credentials and endpoints.
ENV AWS_EC2_METADATA_DISABLED=true \
    AWS_PAGER="" \
    PYTHONUNBUFFERED=1
WORKDIR /work
ENTRYPOINT ["python", "/opt/conformance/matrix.py"]

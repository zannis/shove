# The official AWS Emulator, pinned, for the SNS/SQS tests, examples and the
# SQS stress binary. AWS publishes no prebuilt image, only signed packages.
#
# Bumping the version: download both RPMs and their `.sig` files from
# https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/, verify
# each with `gpg --verify` against https://downloads.aws.com/keys/gpg/current.asc
# (fingerprint 98BC F336 A3BE 53B7 34E9 67C5 2E5B F49B D940 F624), then pin the
# `sha256sum` of each verified file below and the tag in aws_emulator.rs. AWS
# publishes no checksum files, so these digests were computed locally from
# packages whose GPG signature verified on 2026-12-16.
FROM public.ecr.aws/amazonlinux/amazonlinux:2023-minimal
RUN set -eu; \
    version=1.0.1288; \
    arch="$(uname -m)"; \
    case "$arch" in \
      x86_64) sum=6a46ecf25024761cb5312c6ddd9f3eb53590dae87358ae8774852910eb81c426 ;; \
      aarch64) sum=4738906771eb5bfa2c85418d9072074db9d336ebfe098d2fec2bbba20e02d96d ;; \
      *) echo "no pinned AWS Emulator package for $arch" >&2; exit 1 ;; \
    esac; \
    curl -fsSLo /tmp/aws-emulator.rpm \
      "https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/aws-emulator-${version}-1-${arch}.rpm"; \
    echo "$sum  /tmp/aws-emulator.rpm" | sha256sum -c -; \
    rpm -i /tmp/aws-emulator.rpm; \
    rm /tmp/aws-emulator.rpm; \
    mkdir -p /home/emulator; \
    chown 1000 /home/emulator
USER 1000
ENV HOME=/home/emulator EMULATOR_BIND_ADDRESS=0.0.0.0 EMULATOR_TELEMETRY=off
ENTRYPOINT ["aws-emulator", "--auth", "off", "--telemetry", "off"]

# syntax=docker/dockerfile:1.7

FROM ironsh/iron-proxy:0.61.0@sha256:973b7adf44a12ded3b58cf67af35a80a8304d82bef0fb943e6467fe4f4020573

# Root only to install packages; the proxy itself runs as the fixed non-root
# user below.
USER root
RUN --mount=type=cache,target=/var/cache/apk,sharing=locked \
    apk add --update-cache --cache-dir /var/cache/apk curl jq

# A fixed numeric uid/gid, so Kubernetes can verify runAsNonRoot from the image
# and api-rs's default pod securityContext (runAsUser/runAsGroup 65532) matches
# it. The entrypoint writes only /etc/iron-proxy and /certs (emptyDir volumes in
# the per-sandbox proxy pods; owned by this user here for runs without them).
RUN addgroup -S -g 65532 iron-proxy \
    && adduser -S -D -H -h /nonexistent -s /sbin/nologin -u 65532 -G iron-proxy iron-proxy \
    && install -d -o 65532 -g 65532 -m 0755 /etc/iron-proxy /certs

COPY services/iron-proxy/iron-proxy.yaml /usr/local/share/iron-proxy/proxy.yaml.default
COPY services/iron-proxy/iron-proxy-tenancy.yaml /usr/local/share/iron-proxy/tenancy.yaml
COPY --chmod=755 services/iron-proxy/entrypoint.sh /entrypoint.sh

USER 65532:65532

EXPOSE 8080

ENTRYPOINT ["/entrypoint.sh"]

#!/bin/sh
# Run from an operator account with an explicit Kontiner context.
set -eu
umask 077
: "${KONTINER_ZONE:?set the application zone}"
: "${KONTINER_EMAIL:?set the ACME contact}"
: "${KONTINER_DNS_PLUGIN:?set the installed Certbot DNS plugin}"
: "${KONTINER_DNS_CREDENTIALS:?set the plugin credentials file}"
: "${KONTINER_KT:?set the absolute path to kt}"
case "$KONTINER_ZONE" in ''|*[!a-z0-9.-]*|.*|-*|*..*|*.) exit 2;; esac
case "$KONTINER_DNS_PLUGIN" in dns-*[!a-z0-9-]*|'') exit 2;; dns-*) ;; *) exit 2;; esac
case "$KONTINER_KT" in /*) ;; *) exit 2;; esac
name="kontiner-$KONTINER_ZONE"
certbot certonly --non-interactive --agree-tos --email "$KONTINER_EMAIL" \
  --keep-until-expiring --cert-name "$name" --authenticator "$KONTINER_DNS_PLUGIN" \
  "--$KONTINER_DNS_PLUGIN-credentials" "$KONTINER_DNS_CREDENTIALS" -d "*.$KONTINER_ZONE"
dir="/etc/letsencrypt/live/$name"
openssl x509 -in "$dir/fullchain.pem" -noout -checkend 86400
"$KONTINER_KT" secret set traefik platform-wildcard \
  --from-file "tls.crt=$dir/fullchain.pem" --from-file "tls.key=$dir/privkey.pem"

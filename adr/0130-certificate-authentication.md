# ADR 0130 – Certificate authentication for both protocol versions

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Add an explicit certificate-only listener to [ADR 0129](0129-tls-proxy.md).
Offer SASL EXTERNAL exclusively on this listener. Keep password endpoints
independent. The same account can still use its password on those endpoints.
Do not start a password worker on a certificate listener.

The trusted HAProxy service requires and verifies a client certificate and
looks up the SHA-256 digest of its DER encoding in an operator-managed map.
The client cannot select a name by changing its certificate subject. The
[HAProxy sample](../deploy/haproxy-mtls.cfg) uses a private
[PROXY v2 TLV](https://docs.haproxy.org/3.2/configuration.html#5.2-set-proxy-v2-tlv-fmt)
with type 0xe0. Require exactly one such mapping with the prefix
`account:` followed by a nonempty UTF-8 username of at most 255 bytes
without control characters. Reject missing or duplicate mappings.
Require PP2_CLIENT_SSL, PP2_CLIENT_CERT_CONN and a zero verification
status in the SSL TLV. A resumed session reporting only a previous
certificate cannot authenticate. The sample disables session caching
and TLS tickets. The trusted UID and socket directory restrictions from
ADR 0129 apply. A process running under this UID can assert any identity.

For both StartOk and SASL Init, accept an empty authorization identity
or an exact match for the mapped account. Do not delegate identity.
[The EXTERNAL mechanism](https://www.rfc-editor.org/rfc/rfc4422.html#appendix-A)
relies on the transport for authentication. Keep the validated frame in
the connection buffer while PostgreSQL selects the account and active
vhost grant and reserves a lease under the normal connection limits.
Only return SASL success after the transaction commits. Use the same
permissions, published user-id checks, channel quotas and periodic grant
reviews as password sessions.

## Operation

Provision a broker account and grant it access to the intended vhost.
Install the server key and certificate as in ADR 0129. Install trusted
client CA certificates in /etc/haproxy/clients.crt. For each authorized
leaf certificate generate one line for /etc/haproxy/accounts.map.
For example, to map client.crt to alice, run this in Bash.

```bash
set -euo pipefail
digest=$(openssl x509 -in client.crt -outform DER | sha256sum | cut -d ' ' -f 1)
printf '%s account:alice\n' "$digest"
```

Restrict write access to the map, CA bundle and proxy configuration to the
service administrator. Check and reload HAProxy after any change. Use a
dedicated backend socket and the same private directory setup as ADR 0129.

```sh
amqp-sql serve --postgres --accounts \
  --mtls-proxy "$(id -u amqp-proxy):/run/amqp-sql/amqps.sock"
```

Configure clients to verify the server name and chain, present their
certificate and private key, and select EXTERNAL. Rotate a certificate by
adding the new fingerprint, switching clients and removing the old entry.
Mappings follow the **username**. Remove every mapping before reusing a
username. Map changes affect new TLS handshakes. To revoke live access,
revoke the database grant as well. A grant revision change invalidates
existing sessions through the normal account review.

## Verification

Run the TLS suite from ADR 0129. It exercises Pika and Qpid Proton with
a mapped certificate, an unmapped certificate with the same subject,
missing certificates, revoked grants and cross-protocol delivery.
The socket tests also cover password fallback, explicit authorization
identities, live revocation and connection caps. Property tests, fuzz
inputs and instruction benchmarks cover both SASL encodings and the
private TLV.

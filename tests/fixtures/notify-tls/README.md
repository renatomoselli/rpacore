# Notification TLS test fixtures

Files for the local HTTPS server in `tests/notify_servers.py`. They exist only so
tests can prove that a webhook sends nothing unless the server certificate and
host name verify.

- `ca.pem` is a test certificate authority. The tests trust it by setting
  `SSL_CERT_FILE` to this file.
- `server.pem` and `server.key` are a server certificate signed by that CA and
  its private key. The certificate has the single name `IP:127.0.0.1`, so a
  request to `localhost` is the wrong-host-name case on the same server.

**The private key is public and test-only.** It protects nothing and is
committed on purpose. A secret scanner may flag `server.key`; that finding is
expected and safe to dismiss. Never use these files outside the test suite, and
never add `ca.pem` to a real trust store. The CA's own private key was deleted
after signing, so no further certificate can be issued from it.

Both certificates use EC P-256, are valid from 2026-01-01 to 2126-12-31, and
pass strict X.509 checks (`ssl.VERIFY_X509_STRICT`, the Python 3.13+ default).
The CA has a critical `CA:TRUE` and `keyCertSign`. The server certificate has
`CA:FALSE`, `digitalSignature`, `serverAuth`, and both key identifiers.

## Regenerating

Run in an empty directory with OpenSSL 3.4 or newer (Git for Windows ships it
under `usr/bin`). In Git Bash set `MSYS_NO_PATHCONV=1` first so `-subj` is not
rewritten as a path.

```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout ca.key -out ca.pem \
  -not_before 20260101000000Z -not_after 21261231235959Z \
  -subj "/CN=rpacore notification test CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign" \
  -addext "subjectKeyIdentifier=hash"
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout server.key -out server.csr \
  -subj "/CN=rpacore notification test server"
cat > server.ext <<'EOF'
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid
subjectAltName = IP:127.0.0.1
EOF
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
  -out server.pem -not_before 20260101000000Z -not_after 21261231235959Z \
  -extfile server.ext
rm -f ca.key server.csr server.ext ca.srl
sed -i 's/\r$//' ca.pem server.pem server.key
openssl verify -CAfile ca.pem -x509_strict server.pem
```

The last command must print `server.pem: OK`. Copy `ca.pem`, `server.pem` and
`server.key` into this directory.

$ErrorActionPreference = "Stop"
$dir = Join-Path $PSScriptRoot "certs"
New-Item -ItemType Directory -Force -Path $dir | Out-Null
@"
[req]
distinguished_name = dn
[dn]
"@ | Set-Content -Encoding ascii "$dir/min.cnf"
@"
subjectAltName=DNS:localhost,DNS:nats-1,DNS:nats-2,DNS:nats-3,DNS:leaf,DNS:a1,DNS:a2,DNS:b1,DNS:b2,IP:127.0.0.1
"@ | Set-Content -Encoding ascii "$dir/san.cnf"
@"
extendedKeyUsage=clientAuth
"@ | Set-Content -Encoding ascii "$dir/client-ext.cnf"
openssl req -config "$dir/min.cnf" -x509 -newkey rsa:2048 -nodes -keyout "$dir/ca.key" -out "$dir/ca.crt" -days 2 -subj "/CN=chaoslab-ca"
openssl req -config "$dir/min.cnf" -newkey rsa:2048 -nodes -keyout "$dir/server.key" -out "$dir/server.csr" -subj "/CN=nats"
openssl x509 -req -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial -out "$dir/server.crt" -days 2 -extfile "$dir/san.cnf"
openssl req -config "$dir/min.cnf" -newkey rsa:2048 -nodes -keyout "$dir/client.key" -out "$dir/client.csr" -subj "/CN=chaoslab-client"
openssl x509 -req -in "$dir/client.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial -out "$dir/client.crt" -days 2 -extfile "$dir/client-ext.cnf"
Write-Host "Generated dev certs in $dir"

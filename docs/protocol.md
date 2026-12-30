# Photon wire contract

The server targets the stable Spectrum project API and Advanced iMessage v1
used by Albedo. It uses TLS gRPC for all 51 iMessage methods. The separate
Photon Beta REST API uses different credentials.

[`imessage.pb`](../src/photon_mcp/protocol/imessage.pb) is a protobuf
`FileDescriptorSet` compiled from the schemas in
[`@photon-ai/advanced-imessage` 2.5.0](https://www.npmjs.com/package/@photon-ai/advanced-imessage/v/2.5.0).
Photon pins the source to
`buf.build/photon-hq/imessage:384652531abe4c26a863a54b5a48ed7e`.
The wheel includes the [Photon](../src/photon_mcp/protocol/LICENSE.photon),
[Google APIs](../src/photon_mcp/protocol/LICENSE.googleapis), and
[protobuf](../src/photon_mcp/protocol/LICENSE.protobuf) license notices.

[The codec](../src/photon_mcp/protocol.py) loads the bundled descriptors
into a private pool. [Tool schemas](../src/photon_mcp/schema.py) and
[gRPC paths](../src/photon_mcp/transport.py) use the same method descriptors.
There is no runtime compiler or Node dependency.

## Reproduce the descriptor

Run from the checkout with `uv`, `curl`, `tar`, and `shasum`.

```sh
set -eu
dest="$PWD/src/photon_mcp/protocol/imessage.pb"
work=$(mktemp -d)
(
  cd "$work"
  export LC_ALL=C
  curl -fsSL https://registry.npmjs.org/@photon-ai/advanced-imessage/-/advanced-imessage-2.5.0.tgz -o sdk.tgz
  echo 'cef0074b9f0e414a987b30e53386d7c77b7d6e20f3af132ab52f122b484f575a  sdk.tgz' | shasum -a 256 -c -
  tar -xzf sdk.tgz package/proto
  cd package/proto
  uv run --no-project --python 3.15 --with grpcio-tools==1.86.1 \
    python -m grpc_tools.protoc -I. --include_imports \
    --descriptor_set_out="$work/imessage.pb" photon/imessage/v1/*_service.proto
)
cmp "$work/imessage.pb" "$dest"
```

The descriptor's SHA-256 is
`f5bb451425867d77277be331b969c63dfb49b862be1026d1a89365fea26c7a97`.
When updating Photon, review schema and license changes, update the method
descriptions and examples, and rerun the [unary](../tests/test_account.py)
and [streaming](../tests/test_server.py) contract tests. The tests compare
the exposed methods against the descriptor and exercise a local TLS service.

## Local endpoints

For development, `PHOTON_SPECTRUM_HOST` overrides
`https://spectrum.photon.codes`, `PHOTON_DASHBOARD_HOST` overrides
`https://app.photon.codes`, and `SPECTRUM_IMESSAGE_ADDRESS` overrides
`imessage.spectrum.photon.codes:443` for shared lines. The HTTP clients
require HTTPS except on loopback and do not follow redirects. The gRPC
transport always uses TLS. Keep production credentials out of test
environments.

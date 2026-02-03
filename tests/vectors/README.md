# Protocol Test Vectors

Test vectors for validating Kafka wire protocol implementation.

## Format

Each vector file exports:
- bytes: Raw protocol bytes (hex)
- decoded: Decoded structure
- expectedResponse: Expected response

## Sources

- Real Kafka (tcpdump capture)
- Franz-go test suite
- Redpanda compatibility tests

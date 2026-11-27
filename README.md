# Rate-Limited Model Access Gateway

A concurrent HTTP/1.1 gateway, written in Java 21, that sits in front of a language-model endpoint and decides who gets through. For each `POST /chat` request it:

1. reads the current 60-second window from an RFC 868 Time server,
2. queries a WHOIS registry for the caller's tier and atomically increments the caller's counter in Redis, both **concurrently**,
3. then either forwards the query to the model or returns `429 Too Many Requests`.

The gateway is a server to the client and a client to four backends, each speaking a different wire protocol: raw 4-byte binary, CRLF text, RESP2 and HTTP/JSON. It uses no libraries. I wrote the HTTP/1.1 parsing and the Time, WHOIS and Redis clients by hand over `java.net.Socket`; the model client was provided.

```text
client ──HTTP/1.1──▶ Gateway ──TCP──▶ Time   (RFC 868, 4 bytes, big-endian, unsigned)
                        │
                        ├──TCP──▶ WHOIS  (UserID\r\n → "Tier: REGISTERED")   ┐ run
                        ├──TCP──▶ Redis  (*2 $4 INCR $n usage:<win>:<user>)  ┘ concurrently
                        │
                        └──HTTP──▶ fLLM  (only if attempt ≤ tier limit)
```

| Tier | Requests per 60 s window |
|---|---:|
| `DEFAULT` (or no WHOIS record) | 3 |
| `REGISTERED` | 10 |

## What I built vs. what was provided

This was Project 1 for a computer networks course. The instructor supplied the starter environment and gave permission to publish it.

**I implemented** these seven methods in `Gateway.java`:

| Method | What it does |
|---|---|
| `serve()` | Request pipeline: routing (404/405), Time → key construction, concurrent WHOIS + Redis fan-out on virtual threads, future cancellation and interrupt handling, tier decision, fLLM call |
| `readRequest()` | HTTP/1.1 request-line and header parsing: case-insensitive and duplicate-rejecting headers, `X-User-ID` / `Content-Type` / `Content-Length` validation, reading exactly `Content-Length` body bytes |
| `readLine()` | CRLF line reader that rejects bare LF and enforces a cumulative 16 KiB header budget shared across lines |
| `currentWindow()` | RFC 868 client: reads 4 bytes and decodes them as an **unsigned** 32-bit big-endian value |
| `lookupTier()` | WHOIS client: reads to EOF under an 8 KiB cap, maps "No such domain" to `DEFAULT`, and rejects malformed or duplicate tiers |
| `increment()` | RESP2 client: encodes `INCR` as a bulk-string array and parses the `:<n>` integer reply |
| `writeResponse()` (5-arg) | Response framing: byte-accurate UTF-8 `Content-Length`, `Connection: close`, extra headers |

**Provided by the instructor:**
- `main()`, `GatewayConfig`, `readBackendLine()`, `writeSafely()`
- the `FakeLLMClient` class
- everything under `services/`, including the Time, WHOIS and Redis-compatible servers and the packaged ELIZA model `eliza-provider.jar`
- `start.sh`
- `PROMPT.md`, the assignment specification

## Build and run

You need Java 21 or newer. There is no build step: Java's single-file source mode compiles on launch.

```bash
# terminal 1: start the four backend services
./start.sh

# terminal 2: start the gateway on :8080
java Gateway.java
```

Send a request:

```bash
curl -i -X POST \
  -H "X-User-ID: alice" \
  -H "Content-Type: text/plain" \
  --data "How are you today?" \
  http://127.0.0.1:8080/chat
```

```text
HTTP/1.1 200 OK
Content-Type: text/plain; charset=utf-8
Content-Length: 42
Connection: close

What part of that stands out most to you?
```

`alice` is `REGISTERED`. Any ID without a WHOIS record is `DEFAULT`. Run `java Gateway.java --help` for port, model and timeout options.

## Verification

These checks were run against the provided services with the gateway on port 18081:

```text
default user, 5 sequential requests     200 200 200 429 429
registered user (alice), 12 requests    10 × 200, then 429
20 concurrent requests, one new user    3 × 200, 17 × 429    ← exactly the limit, no over-admission
GET /chat (valid headers)               405 + "Allow: POST"
POST /other                             404
HTTP/1.0, bare LF, duplicate header,
short body, bad X-User-ID, JSON body    400
Redis killed mid-run                    502 "A backend service failed."
```

The concurrent burst is the key result. No counter lives in the gateway. Correctness comes from Redis `INCR` returning the post-increment value atomically, so 20 racing requests receive attempt numbers 1 through 20 and exactly three are at or under the limit.

## Bugs I fixed

My first committed draft (`f21646a`) had two bugs, both fixed in the final version:

- **A client error was reported as a server error.** An invalid `X-User-ID` threw `UnsupportedOperationException` instead of the `RequestException` used for client errors. `serve()` maps any non-`RequestException` to **502 Bad Gateway**, so a malformed header was blamed on the backends. It now throws `RequestException` and returns 400.
- **The response writer threw after writing.** `writeResponse()` still ended with the starter's `throw new UnsupportedOperationException(...)` *after* flushing. Every successful response was followed by an exception, which the generic handler turned into a second, 502 response on the same socket.

## Known limitations

- **Fixed windows allow a boundary burst.** A caller can send its full quota at 0:59 and again at 1:00. A sliding-window or token-bucket limiter would smooth that.
- **Every request opens three fresh backend TCP connections.** Pooling the Redis and WHOIS connections would cut latency.
- **Error text is close to the spec, not exact.** The 404, 405 and 429 bodies differ slightly from the specification. For example, it returns `Rate Limit Exceeded for <id>` where the spec has `Rate limit exceeded for <id>.`.

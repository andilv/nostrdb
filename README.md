# nostrdb

![ci](https://github.com/damus-io/nostrdb/actions/workflows/c-cpp.yml/badge.svg)

The unfairly fast nostr database backed by lmdb.

nostrdb stores nostr events as a custom in-memory representation that enables
zero-copy and O(1) access to all note fields. This is similar to flatbuffers
but it is custom built for nostr events.

These events are then memory-mapped inside lmdb, enabling insanely fast,
zero-copy access and querying.

This entire design of nostrdb is copied almost entirely from strfry[1], the
fastest nostr relay. The difference is that nostrdb is meant to be embeddable
as a C library into any application with full nostr query support.

[1]: https://github.com/hoytech/strfry

## API

The API is *very* unstable. nostrdb is in heavy development mode so don't
expect any of the interfaces to be stable at this time.

## Go relay

This repository now also includes a production-oriented Go relay binary,
implemented on top of nostrdb via cgo.

### Features

- WebSocket relay server with Nostr client message handling
- NIP-11 relay information document over HTTP
- Event publish support with id, signature, size, and created_at validation
- REQ / CLOSE / COUNT / EOSE flow support
- Real-time subscription fanout backed by nostrdb subscriptions
- NIP-50 search support through nostrdb filter search fields
- Configurable operational limits for subscriptions, filters, event size, and content size
- Graceful shutdown and permissive CORS for browser-based clients

### Supported NIPs

The relay advertises support for: NIP-01, NIP-02, NIP-04, NIP-09, NIP-11,
NIP-12, NIP-15, NIP-16, NIP-20, NIP-22, NIP-26, NIP-28, NIP-33, NIP-40,
NIP-42, NIP-45, NIP-50, NIP-59, NIP-65, and NIP-70.

Some of these are interoperability/advertisement level support based on relay
behavior and stored event handling. Features that require additional business
logic beyond generic event transport can be layered on top of this server.

### Building the relay

1. Build the C library dependencies as usual.
2. Build the static library:

```bash
make lib
```

3. Build the Go relay:

```bash
go build -o nostrdb-relay ./relay.go
```

### Running

```bash
./nostrdb-relay --db ./relaydb --bind :7777
```

Useful endpoints:

- `GET /` with `Accept: application/nostr+json` for the NIP-11 document
- `GET /healthz` for a simple health probe
- WebSocket upgrade on `/` for relay traffic

## CLI

nostrdb comes with a handy `ndb` command line tool for interacting with nostrdb
databases. The tool is relatively new, and only supports a few commands.

### Usage

```
usage: ndb [--skip-verification] [-d db_dir] <command>

commands

	stat
	search [--oldest-first] [--limit 42] <fulltext query>
	query [-k 42] [-k 1337] [-l 42]
	import <line-delimited json file>

settings

	--skip-verification  skip signature validation
	-d <db_dir>          set database directory
```

### Building

```bash
$ make ndb
```

### Fulltext Queries

nostrdb supports fulltext queries. You can import some test events like so:

```
$ make testdata/many-events.json
$ ndb --skip-verification import testdata/many-events.json
$ ndb search --limit 2 --oldest-first 'nosy ostrich'

[01] K<'ostrich' 7 1671217526 note_id:253309>
Q: What do you call a nosy ostrich?
A: A nosTrich!
```

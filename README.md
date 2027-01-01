# Carbonapi: high-performance Graphite front-end

[![Build Status](https://travis-ci.com/bookingcom/carbonapi.svg?branch=master)](https://travis-ci.com/bookingcom/carbonapi)
[![Go Report Card](https://goreportcard.com/badge/github.com/bookingcom/carbonapi)](https://goreportcard.com/report/github.com/bookingcom/carbonapi)

Carbonapi is a Go-based Graphite frontend. It provides two binaries,
`carbonapi` and `carbonzipper`, that unify responses from multiple Graphite
backends and provide math and graphing functions.

This project is run in production at Booking.com. We are in the process of
documenting its installation and setup, but can answer any questions that
interested persons have.

CarbonAPI supports a significant subset of graphite functions; see
[COMPATIBILITY](COMPATIBILITY.md). In our testing it has shown to be 5x-10x
faster than requesting data from graphite-web.

[Prometheus API and sealed reader](prom/README.md)

See the [performance spec](docs/spec/performance.md) for regression budgets.

## DST-aligned comparisons

`timeShift(metric, '7d', true, true)` enables the optional `alignDST` argument.
It uses the render request's IANA `tz` parameter, falling back to the configured
`tz` (and then the local timezone). For example:

```text
/render?target=timeShift(metric,'7d',true,true)&format=json&tz=Europe/Amsterdam
```

For a winter request compared with the preceding summer week, this fetches
169 hours earlier; the spring equivalent fetches 167 hours earlier. Each weekly
lag is calculated separately, so a three-week baseline can use:

```text
averageSeries(timeShift(metric,'7d',true,true),timeShift(metric,'14d',true,true),timeShift(metric,'21d',true,true))
```

Omitting `alignDST`, or setting it to false, keeps fixed-duration shifts. UTC and
fixed-offset timezones have no DST correction. Like graphite-web, a single
correction is not applied when either range spans a clock change; this option
does not perform point-by-point calendar resampling of missing or repeated hours.
The existing `resetEnd` limitation is unchanged.

## Build

To build both the `carbonapi` and `carbonzipper` binaries, run:

```
make
```

The default build links a pinned zlib-ng 2.3.3 static library for backend gzip
decoding. The first build needs a C compiler, Make, curl, tar and internet access;
the source archive is verified by SHA-256 and its tests run before installation
under `.build/zlib-ng`. No system libraries are installed or replaced. The native
`zng_*` API leaves response compression and Cairo/libpng on their existing paths.
Remove `.build/zlib-ng` (or run `make clean`) to rebuild the dependency.

`make build TAGS='-tags cairo,nativegzip'` retains system-zlib decoding.
`make nocairo` retains the portable Go decoder without either native dependency.
Backend streaming and native gzip decoding are enabled by default. Builds without
native gzip support use the portable Go decoder automatically.

To build the binaries with debug symbols, run:

```
make debug
```

**Note**: build process might require pkg-config to be installed:

### Mac OS X

find pkg-config version on you want to install and run script below with replaced "VERSION_TO_INSTALL":
```
PKG_CONFIG_VERSION="VERSION_TO_INSTALL" bash -c 'curl https://pkgconfig.freedesktop.org/releases/pkg-config-$PKG_CONFIG_VERSION.tar.gz -o pkgconfig.tgz'
mkdir pkg-config && tar -zxf pkgconfig.tgz -C pkg-config --strip-components 1 && cd pkg-config
```
There is a circular dependency between pkg-config and glib. To break it, pkg-config includes a version of glib, which is enough to break the dependency cycle and compile it with  --with-internal-glib key:

```
env LDFLAGS="-framework CoreFoundation -framework Carbon" ./configure --with-internal-glib && make install
```

We do not provide packages for install at this time. Contact us if you're
interested in those.

## Run

Backend HTTP requests use the standard Go `http.Transport` by default, with
the configured connection pool, idle timeout, connect timeout and keepalive.
Set `CARBONAPI_SYNC_BACKEND_HTTP=1` to opt into the synchronous backend HTTP
transport. Only the exact value `1` enables it; unset, empty, `0` and other
values use the standard transport. Changing the variable requires a restart.
Keep `CARBONAPI_SYNC_BACKEND_HTTP=0` when rolling back to an older binary if
the standard transport should remain selected.

The following performance paths are enabled by default. No environment overrides
are needed to enable them. Set an individual variable to `0` before starting the
process to use its previous path; unset, empty and `1` all leave it enabled.

| Environment variable | Default path | Path with `0` |
| --- | --- | --- |
| `CARBONAPI_STREAM_RENDER` | Stream backend render responses | Buffer responses before decoding |
| `CARBONAPI_NATIVE_GZIP` | Native backend gzip decoder, when built in | Go gzip decoder |
| `CARBONAPI_PACK_BACKEND_POINTS` | Packed backend points for replica merging | Separate values and absence arrays |
| `CARBONAPI_STABLE_RENDER_BATCH` | Stable groups when render batching is configured | Previous render batching |

These switches retain their existing scope: native gzip requires a native-enabled
build, packed points require streaming, and stable batching follows the configured
globbing mode and batch size. Changing a switch requires a process restart.

When removing existing `=1` overrides from a service manager, first deploy a binary
with these defaults. Restore the overrides before rolling back to an older binary
if the optimized paths should remain enabled.

Run the full stack `carbonapi` -> `zipper` -> `go-carbon` with:

```
docker-compose up
```

You can feed in sample data with:

```
echo "test.test 5 `date +%s`" | nc -c localhost 2003
```

and get it back with:

```
curl 'http://localhost:8081/render?target=test.test&format=json&from=-10m'
```

## Requirements

We officially support `go 1.19`.

## OSX Build Notes

Some additional steps may be needed to build carbonapi with cairo rendering on
MacOSX.

Install cairo:

```
brew install Caskroom/cask/xquartz

brew install cairo
```

Xquartz is a required dependency for cairo.

## Backend support

### go-carbon

The main supported backend is [go-carbon](https://github.com/go-graphite/go-carbon) Graphite store.

## Acknowledgement and history

This program was originally developed for Booking.com. With approval
from Booking.com, the code was generalised and published as Open Source
on GitHub, for which the author would like to express his gratitude.

This is Booking.com's fork of
[go-graphite/carbonapi](https://github.com/go-graphite/carbonapi).
That project's current performance characteristics are not sufficient for our
production needs, and we decided it had moved too far ahead for us to be able
to improve them effectively. We thus reverted back to versions 0.9.2 of
carbonapi and 0.74 of carbonzipper, and are moving more slowly in the same
direction as the original project.


## License

This code is licensed under the BSD-2 license.

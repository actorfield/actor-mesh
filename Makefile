# Makefile — actor mesh runtime
#
# ── Build ──────────────────────────────────────────────────────────────────
#   make              build natively for current platform
#   make clean        remove binaries
#
# ── Cross-compile ──────────────────────────────────────────────────────────
#   Requires target libc + nng + lmdb. Use zig or musl-cross for easy setup:
#
#   make linux-arm64  CC="zig cc" TARGET=aarch64-linux-musl
#   make windows-x64  CC="zig cc" TARGET=x86_64-windows-gnu
#   make macos-x64    CC="zig cc" TARGET=x86_64-macos
#
# ── Deps ───────────────────────────────────────────────────────────────────
#   Fedora/RHEL:  dnf install nng-devel lmdb-devel
#   Debian/Ubuntu: apt install libnng-dev liblmdb-dev

CC      ?= gcc
TARGET  ?= native
ZIG     ?= zig

# Use zig cc if gcc not found — zig IS clang + cross-targets
ifeq ($(shell which $(CC) 2>/dev/null),)
  ifeq ($(shell which $(ZIG) 2>/dev/null),)
    $(error neither $(CC) nor $(ZIG) found. Install zig: https://ziglang.org/download)
  endif
  CC := $(ZIG) cc
endif
# ── Dependencies (pkg-config) ──────────────────────────────────────────────
# Include and library paths follow the installed nng/lmdb rather than being
# hard-coded. Homebrew's nng keg ships no .pc file, so pkgconfig/nng.pc in this
# repo supplies one; lmdb ships its own under the keg. On macOS the local
# pkgconfig dir and the Homebrew kegs go on the search path; Linux distro
# packages already register both, so nothing is overridden there.
#
# pkg-config describes the HOST system, so it is only consulted for native
# builds. Cross builds (TARGET != native) keep plain library names and rely on
# the target sysroot / CPATH, exactly as before.
NNG_CFLAGS  :=
NNG_LIBS    := -lnng
LMDB_CFLAGS :=
LMDB_LIBS   := -llmdb

ifeq ($(TARGET),native)
UNAME_S     := $(shell uname -s)
BREW_PREFIX ?= $(shell brew --prefix 2>/dev/null)
ifeq ($(UNAME_S),Darwin)
PKG_CONFIG_PATH := $(CURDIR)/pkgconfig:$(BREW_PREFIX)/opt/lmdb/lib/pkgconfig:$(BREW_PREFIX)/lib/pkgconfig
endif

# Exported for sub-makes, and passed inline to the lookups below so the path is
# honoured even when the ambient environment would not include it.
export PKG_CONFIG_PATH
PC_ENV = $(if $(PKG_CONFIG_PATH),PKG_CONFIG_PATH='$(PKG_CONFIG_PATH)')

PKG_CONFIG  ?= pkg-config
NNG_CFLAGS  := $(shell $(PC_ENV) $(PKG_CONFIG) --cflags nng  2>/dev/null)
NNG_LIBS    := $(shell $(PC_ENV) $(PKG_CONFIG) --libs   nng  2>/dev/null)
LMDB_CFLAGS := $(shell $(PC_ENV) $(PKG_CONFIG) --cflags lmdb 2>/dev/null)
LMDB_LIBS   := $(shell $(PC_ENV) $(PKG_CONFIG) --libs   lmdb 2>/dev/null)

# Where pkg-config is unavailable -- e.g. the Alpine build images, which rely
# on CPATH/LIBRARY_PATH instead -- fall back to plain library names.
ifeq ($(strip $(NNG_LIBS)),)
NNG_CFLAGS :=
NNG_LIBS   := -lnng
endif
ifeq ($(strip $(LMDB_LIBS)),)
LMDB_CFLAGS :=
LMDB_LIBS   := -llmdb
endif
endif

CFLAGS  = -Wall -Wextra -O2 -std=c11 -Iruntime $(NNG_CFLAGS) $(LMDB_CFLAGS)
LDFLAGS =
LIBS    = $(NNG_LIBS) $(LMDB_LIBS)

ifdef ACTOR_MAX_PAYLOAD
CFLAGS += -DACTOR_MAX_PAYLOAD=$(ACTOR_MAX_PAYLOAD)
endif

ifneq ($(TARGET),native)
  CFLAGS  += -target $(TARGET)
endif

.PHONY: all actor mesh-proxy clean test-bus test-mesh test-concurrency test-isolation linux-arm64 macos-x64 macos-arm64 windows-x64

all: actor mesh-proxy actor-confine

bin/:
	mkdir -p bin

actor: runtime/main.c runtime/actor.c runtime/actor_isolation.c runtime/bus.c runtime/actor.h \
       runtime/actor_tuple.h runtime/actor_uuid.h runtime/actor_isolation.h runtime/bus.h | bin/
	$(CC) $(CFLAGS) $(LDFLAGS) runtime/main.c runtime/actor.c runtime/actor_isolation.c runtime/bus.c $(LIBS) -o bin/actor

mesh-proxy: proxy/proxy.c runtime/bus.c runtime/bus.h | bin/
	$(CC) $(CFLAGS) $(LDFLAGS) proxy/proxy.c runtime/bus.c $(LIBS) -o bin/mesh-proxy

# No $(LIBS): this links the isolation unit alone and never touches nng.
actor-confine: tools/actor-confine.c runtime/actor_isolation.c runtime/actor_isolation.h | bin/
	$(CC) $(CFLAGS) $(LDFLAGS) tools/actor-confine.c runtime/actor_isolation.c -o bin/actor-confine

# A burst through the forwarder arrives whole (#15). Needs only nng, so it
# runs on macOS too.
test-bus: tests/test-bus.c runtime/bus.c runtime/bus.h | bin/
	$(CC) $(CFLAGS) $(LDFLAGS) tests/test-bus.c runtime/bus.c $(NNG_LIBS) -lpthread -o bin/test-bus
	./bin/test-bus

# Core mesh tests.
test-mesh: actor mesh-proxy tests/test-mesh.c | bin/
	$(CC) $(CFLAGS) $(LDFLAGS) tests/test-mesh.c $(NNG_LIBS) -o bin/test-mesh
	./bin/test-mesh

# Concurrency / child-reaping tests. Needs actor + mesh-proxy built first;
# run from the repo root so ./bin/... resolves.
test-concurrency: actor mesh-proxy tests/test-concurrency.c | bin/
	$(CC) $(CFLAGS) $(LDFLAGS) tests/test-concurrency.c $(NNG_LIBS) -o bin/test-concurrency
	./bin/test-concurrency

# Isolation tests. Needs actor + mesh-proxy built first; run from the repo
# root so ./bin/... resolves.
test-isolation: actor mesh-proxy actor-confine tests/test-isolation.c | bin/
	$(CC) $(CFLAGS) $(LDFLAGS) tests/test-isolation.c $(NNG_LIBS) -o bin/test-isolation
	./bin/test-isolation

clean:
	rm -rf bin/

# Cross-compile convenience targets — use with CC=zig or CC=clang + sysroot
# Cross-compile targets (use CC=zig cc). Linux works out of box.
# Windows/macOS need extra SDK — use build.sh for those.
linux-arm64:
	$(MAKE) CC="$(CC)" TARGET=aarch64-linux-musl

linux-x64-static:
	$(MAKE) CC="$(CC)" TARGET=x86_64-linux-musl

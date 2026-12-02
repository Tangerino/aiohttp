# Autobahn|Testsuite runner for the aiohttp WebSocket client.
# MIT license; Copyright (c) 2026 Carlos Tangerino
#
# Autobahn|Testsuite (https://github.com/crossbario/autobahn-testsuite) is the
# de-facto conformance suite for RFC 6455. Its "fuzzing server" drives a client
# through a few hundred cases (framing, fragmentation, pings, UTF-8, close
# handling, ...) and grades each one. The client side of the protocol is tiny:
#
#   /getCaseCount                 the server sends the number of cases, then closes
#   /runCase?case=N&agent=NAME    echo every message back until the server closes
#   /updateReports?agent=NAME     the server writes the report, then closes
#
# Start the server (Docker), then run this file on either runtime:
#
#   $ docker run --rm -p 9001:9001 \
#         -v "$PWD/autobahn/config:/config" -v "$PWD/autobahn/reports:/reports" \
#         crossbario/autobahn-testsuite
#   $ python test_autobahn.py                 # CPython
#   $ micropython test_autobahn.py            # MicroPython (unix port)
#   $ python test_autobahn.py 1 40            # only cases 1..40
#
# The HTML report lands in autobahn/reports/clients/index.html. When the JSON
# index next to it is readable from here (same machine as the server), a summary
# is printed and the exit status is 1 if any case is graded FAILED and is not
# listed in autobahn/known_failures.txt.
#
# On a board: bring WiFi up first, point AUTOBAHN_URL at the machine running the
# server, and read the report there.

import sys

# ruff: noqa: E402
sys.path.insert(0, '.')

import asyncio
import json

import aiohttp

# ===========================================================================
# CONFIG
# ===========================================================================

# Where the fuzzing server listens.
AUTOBAHN_URL = 'ws://127.0.0.1:9001'

# Name this client is reported under; one column per agent in the report.
AGENT = 'aiohttp-' + sys.implementation.name

# A case that takes longer than this is abandoned (the server grades it).
CASE_TIMEOUT = 60

# Written by the server on /updateReports (the Docker volume in the header).
REPORT_INDEX = 'autobahn/reports/clients/index.json'

# Cases known to be graded FAILED today: "<agent> <case id>" per line, '#'
# comments allowed. They are reported but do not fail the run, so the exit
# status flags regressions only. Shrink this file as the client improves.
KNOWN_FAILURES = 'autobahn/known_failures.txt'

# Grades that count as a pass. NON-STRICT is acceptable-but-lenient behaviour,
# INFORMATIONAL has no right answer, UNIMPLEMENTED is an optional feature.
PASSING = ('OK', 'NON-STRICT', 'INFORMATIONAL', 'UNIMPLEMENTED')


def log(msg):
    print(msg)


async def get_case_count():
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(AUTOBAHN_URL + '/getCaseCount') as ws:
            return int(await ws.receive_str())


async def echo(url):
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(url) as ws:
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    await ws.send_str(msg.data)
                elif msg.type == aiohttp.WSMsgType.BINARY:
                    await ws.send_bytes(msg.data)


async def run_case(case):
    """Run one case. Returns '' when the session ended normally, else a note.

    Many cases are deliberate protocol violations: the server expects the client
    to fail the connection, so an exception here is not by itself a failure. The
    server's grade is what counts; the note is only for the log.
    """
    url = '%s/runCase?case=%d&agent=%s' % (AUTOBAHN_URL, case, AGENT)
    try:
        await asyncio.wait_for(echo(url), CASE_TIMEOUT)
    except asyncio.TimeoutError:
        return 'timeout after %d s' % CASE_TIMEOUT
    except Exception as e:  # noqa: BLE001 - keep going, the server grades the case
        return repr(e)
    return ''


async def update_reports():
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(AUTOBAHN_URL + '/updateReports?agent=' + AGENT) as ws:
            async for _ in ws:
                pass


def case_key(case_id):
    return tuple(int(part) for part in case_id.split('.'))


def load_known_failures():
    known = set()
    try:
        with open(KNOWN_FAILURES) as f:
            for line in f:
                line = line.split('#')[0].strip()
                if line:
                    agent, case_id = line.split()
                    if agent == AGENT:
                        known.add(case_id)
    except OSError:
        pass
    return known


def summarize():
    """Print the server's grades for this agent. Returns the exit status."""
    try:
        with open(REPORT_INDEX) as f:
            index = json.load(f)
    except (OSError, ValueError):
        log('no report at %s (server on another machine?); read it there' % REPORT_INDEX)
        return 0
    results = index.get(AGENT)
    if not results:
        log('agent %s is not in %s' % (AGENT, REPORT_INDEX))
        return 1

    known = load_known_failures()
    counts = {}
    failed = []
    for case_id in sorted(results, key=case_key):
        behavior = results[case_id]['behavior']
        counts[behavior] = counts.get(behavior, 0) + 1
        if behavior not in PASSING:
            failed.append(case_id)

    log('=' * 40)
    log('agent: %s, %d cases' % (AGENT, len(results)))
    for behavior in sorted(counts):
        log('  %-14s %d' % (behavior, counts[behavior]))

    unexpected = [c for c in failed if c not in known]
    fixed = sorted((c for c in known if c not in failed and c in results), key=case_key)
    if failed:
        log('failed (%d): %s' % (len(failed), ' '.join(failed)))
    if fixed:
        log('known failures that now pass, remove them from %s:' % KNOWN_FAILURES)
        log('  ' + ' '.join(fixed))
    if unexpected:
        log('NEW failures (%d): %s' % (len(unexpected), ' '.join(unexpected)))
        return 1
    log('no new failures')
    return 0


async def main():
    total = await get_case_count()
    first = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    last = min(int(sys.argv[2]), total) if len(sys.argv) > 2 else total
    log('agent %s: cases %d..%d of %d at %s' % (AGENT, first, last, total, AUTOBAHN_URL))
    for case in range(first, last + 1):
        note = await run_case(case)
        log('[%d/%d] %s' % (case, last, note or 'done'))
    await update_reports()
    return summarize()


sys.exit(asyncio.run(main()))

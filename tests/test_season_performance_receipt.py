#!/usr/bin/env python3
"""One-shot merged #136 -> #142 benchmark; frozen #141 synthetic fixtures.
Run with the SAME existing SakAnalytics dev interpreter for all checkouts.
See --help. Results are JSON + unmodified Polars IPC evidence.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import runpy
import signal
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

FIXTURE_SOURCE = '58ebf7c35a08acb2b239646d9d00f3068fa37cf9'
BEFORE = '58ebf7c35a08acb2b239646d9d00f3068fa37cf9'
AFTER = '32192c12603524784274df7c938d33b6e13b0190'
XPROBE = 'ea2214bd0357c8dbf1f72c186f47e3546409f90b'
BTK = '31887b1e5f39e85e2e1b23d57896100661cbe039'
PYTH = '697880147927e43202379e3e24927e41c183da1b'
KEYS = ['season', 'team']
SCRIPT = Path(__file__).resolve()


def dump(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, allow_nan=False, indent=2) + '\n', encoding='utf-8')


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_checkout(root, sha):
    root = root.resolve()
    def git(*args):
        return subprocess.check_output(['git', '-C', str(root), *args], text=True).strip()
    if Path(git('rev-parse', '--show-toplevel')).resolve() != root:
        raise ValueError(f'not checkout root: {root}')
    if git('rev-parse', 'HEAD') != sha or git('status', '--porcelain', '--untracked-files=normal'):
        raise ValueError(f'expected clean checkout at {sha}: {root}')
    return root


def import_from(root, module):
    # Every worker imports exactly one subject checkout; no old/new sys.modules alias.
    import importlib
    sys.path.insert(0, str(root))
    mod = importlib.import_module(module)
    if not Path(mod.__file__).resolve().is_relative_to(root.resolve()):
        raise RuntimeError(f'wrong module origin: {mod.__file__}')
    return mod


def prepare_fixtures(source, out):
    from collections import defaultdict, deque
    from datetime import date, timedelta

    generator = import_from(source, "sakalib.synthetic_league")
    import polars as pl
    plans, years, teams = [], {}, {}
    for year in (2022, 2023, 2024):
        plan = generator.plan(seed=year)
        games = generator.expand(plan)
        if not generator.validate_games(plan, games):
            raise ValueError("invalid synthetic witness")
        teams = {r["team"]: {"name": r["team"], "league": r["league"]}
                 for r in plan["annual"]}
        by_pair = defaultdict(deque)
        for game in games:
            by_pair[tuple(sorted((game["home"], game["away"])))].append(game)
        # Fixed circle order; never play a team twice in a date slot.
        circle = sorted(teams)
        records = []
        day = 0
        for _ in range(max(len(queue) for queue in by_pair.values())):
            for _ in range(len(circle) - 1):
                for i in range(len(circle) // 2):
                    key = tuple(sorted((circle[i], circle[-i - 1])))
                    if by_pair[key]:
                        row = by_pair[key].popleft()
                        row["date"] = (date(year, 4, 1) + timedelta(days=day)).isoformat()
                        if not row["date"].startswith(str(year)):
                            raise ValueError("synthetic calendar escaped season")
                        records.append(row)
                circle = [circle[0], circle[-1], *circle[1:-1]]
                day += 1
        if any(by_pair.values()) or len(records) != 858:
            raise ValueError("incomplete synthetic schedule")
        seen = set()
        for row in records:
            for team in (row["home"], row["away"]):
                key = (row["date"], team)
                if key in seen:
                    raise ValueError("double-booked synthetic team")
                seen.add(key)
        if not generator.validate_games(plan, records):
            raise ValueError("calendar adapter changed witness scores")
        years[year] = records
        plans.append({"season": year, "seed": year, "games": len(records),
                      "witness_sha256": hashlib.sha256(json.dumps(
                          records, sort_keys=True, separators=(",", ":")).encode()).hexdigest()})
    config = out / "teams.json"
    dump(config, teams)
    manifest = []
    for name, selected in (("one_season", [2024]), ("three_seasons", [2022, 2023, 2024])):
        rows = [row for year in selected for row in years[year]]
        path = out / (name + ".jsonl")
        pl.DataFrame(rows).write_ndjson(path)
        manifest.append({"name": name, "games": str(path), "teams": str(config),
                         "games_count": len(rows), "seasons": selected,
                         "games_sha256": digest(path), "teams_sha256": digest(config),
                         "input_bytes": path.stat().st_size + config.stat().st_size,
                         "synthetic": True, "plans": [p for p in plans if p["season"] in selected]})
    dump(out / "fixtures.json", manifest)


def same_frame(a, b):
    # This is an exact, schema-aware, order-sensitive check for repeated runs.
    return a.schema == b.schema and a.columns == b.columns and a.equals(b)


def worker(args):
    subject, xprobe, fixture, prefix = map(Path, args[:4])
    scope, sims, repeats, mode = args[4:]
    sa = import_from(subject, 'sakalib.team_season')
    import polars as pl
    probe = import_from(xprobe, 'xprobe')
    f = load(fixture)
    games, config = Path(f['games']), Path(f['teams'])
    if digest(games) != f['games_sha256'] or digest(config) != f['teams_sha256']:
        raise ValueError('fixture digest mismatch')
    teams = load(config)
    trajectory = {'sims': int(sims), 'min_games': 10}
    if scope == 'season_table':
        tg = sa.to_team_games(sa.read_games([games]), teams)
        def call():
            return sa.season_table(tg, trajectory=trajectory)
    else:
        def call():
            return sa.season_table(sa.to_team_games(sa.read_games([games]), teams), trajectory=trajectory)
    report = {'games_sha256': f['games_sha256'], 'teams_sha256': f['teams_sha256'],
              'trajectory': trajectory, 'scope': scope, 'python': sys.version,
              'polars': pl.__version__, 'threads': pl.thread_pool_size(), 'platform': platform.platform()}
    if mode == 'probe':
        expected = call()  # warmup and reference; excluded from tracing/timing
        if expected.shape != (len(f['seasons']) * 12, 248):
            raise ValueError('unexpected report dimensions')
        receipt = probe.resource_probe(call, check=lambda result: same_frame(expected, result),
                                      input_bytes=f['input_bytes'], max_peak_bytes=sys.maxsize,
                                      timing_repeats=int(repeats))
        report.update(resource_probe=receipt, wall_ns_samples=receipt['wall_ns_samples'],
                      python_peak_bytes=receipt['tracemalloc_peak_bytes'],
                      semantic_passed=receipt['semantic_passed'])
        frame = expected
    else:
        frame = call()  # fresh process; BTK observes the entire worker lifetime
    frame.write_ipc(prefix.with_suffix('.arrow'))
    dump(prefix.with_suffix('.json'), report)


def run_child(args, env, timeout, *, meter=None, receipt=None):
    """Use BTK for isolated RSS; terminate the POSIX worker group on timeout."""
    cmd = [sys.executable, '-P', str(SCRIPT), *map(str, args)]
    try:
        if meter is None:
            p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout)
            code, stderr = p.returncode, p.stderr
        else:
            if sys.platform not in ('linux', 'darwin'):
                return {'status': 'unmeasured', 'reason': 'BTK RSS unavailable on this OS'}
            if receipt is None:
                raise ValueError('BTK receipt path is required')
            cmd = [sys.executable, '-S', str(meter), str(receipt), '--', *cmd]
            with subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, start_new_session=True) as p:
                try:
                    _, stderr = p.communicate(timeout=timeout)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(p.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    p.communicate()
                    raise
                code = p.returncode
    except subprocess.TimeoutExpired:
        return {'status': 'unmeasured', 'reason': f'timeout ({timeout}s)'}
    if code:
        return {'status': 'unmeasured', 'reason': f'worker exit {code}', 'stderr': stderr[-6000:]}
    if meter is not None:
        r = load(receipt)
        reading = r['peak_process_rss_bytes']
        if r['returncode'] != 0 or reading['status'] != 'measured' or type(reading['value']) is not int or reading['value'] < 0:
            return {'status': 'unmeasured', 'reason': reading.get('reason') or 'invalid RSS evidence', 'btk_receipt': r}
        return {'status': 'measured', 'rss_peak_bytes': reading['value'], 'btk_receipt': r}
    return {'status': 'measured'}


def compare_frames(before, after, evaluate):
    """Compare all columns including names/order/dtypes and every aligned value."""
    from polars.testing import assert_series_equal
    if any(key not in frame.columns for frame in (before, after) for key in KEYS):
        return {'passed': False, 'reason': 'missing row identity column',
                'before_columns': before.columns, 'after_columns': after.columns}
    # Sort only for diagnostic value comparison; preserve/report original row order.
    akeys, bkeys = before.select(KEYS).rows(), after.select(KEYS).rows()
    unique = bool(akeys and bkeys and len(set(akeys)) == len(akeys) and len(set(bkeys)) == len(bkeys)
                  and all(None not in k for k in [*akeys, *bkeys]))
    a, b = before.sort(KEYS), after.sort(KEYS)
    aligned = unique and a.select(KEYS).rows() == b.select(KEYS).rows()
    matched, mismatched = [], []
    if aligned:
        for col in before.columns:
            if col not in after.columns:
                continue
            try:
                assert_series_equal(a[col], b[col], check_dtypes=False, check_exact=True)
            except AssertionError as exc:
                mismatched.append({'column': col, 'detail': str(exc)[:1500]})
            else:
                matched.append(col)
    facts = {'columns': after.columns, 'schema': [[k, str(v)] for k, v in after.schema.items()],
             'keys': [list(k) for k in bkeys], 'unique': unique, 'aligned': aligned,
             'matched': matched if aligned else None}
    rules = {'column_order': {'col': 'columns', 'op': 'sequence_equals', 'value': before.columns},
             'schema': {'col': 'schema', 'op': 'sequence_equals', 'value': [[k, str(v)] for k, v in before.schema.items()]},
             'row_order': {'col': 'keys', 'op': 'sequence_equals', 'value': [list(k) for k in akeys]},
             'nonempty_unique_keys': {'col': 'unique', 'op': '==', 'value': True},
             'aligned_keys': {'col': 'aligned', 'op': '==', 'value': True},
             'all_column_values': {'col': 'matched', 'op': 'set_equals', 'value': before.columns}}
    verdict = evaluate(facts, rules)
    return {'passed': all(v is True for v in verdict.values()), 'conditions': verdict,
            'before_shape': list(before.shape), 'after_shape': list(after.shape),
            'missing_columns': [k for k in before.columns if k not in after.columns],
            'added_columns': [k for k in after.columns if k not in before.columns],
            'dtype_differences': {k: [str(before.schema[k]), str(after.schema[k])] for k in before.columns
                                  if k in after.columns and before.schema[k] != after.schema[k]},
            'mismatched_columns': mismatched if aligned else None, 'exact_value_columns': matched if aligned else None}


def summarize_metric(a, b, summarize, count):
    """Only adapt raw observations; statistics belong to SakAnalytics."""
    if a is None:
        a = [None] * count
    if b is None:
        b = [None] * count
    if len(a) != count or len(b) != count:
        raise ValueError('sample count differs from the declared plan')
    summary = summarize([(str(i + 1), x, y) for i, (x, y) in enumerate(zip(a, b, strict=True))])
    return {'status': 'measured' if summary['matched_pairs'] == count else 'unmeasured',
            'paired': summary}


def compare_pair(a, b, evaluate, summarize, repeats):
    def single(side, mode, metric):
        value = side[mode].get(metric)
        return [value] if side[mode].get('status') == 'measured' else None

    report = {'wall_ns': summarize_metric(a['probe'].get('wall_ns_samples'),
                                         b['probe'].get('wall_ns_samples'), summarize, repeats)}
    for metric, mode in [('python_peak_bytes', 'probe'), ('rss_peak_bytes', 'rss')]:
        report[metric] = summarize_metric(single(a, mode, metric), single(b, mode, metric), summarize, 1)
    if any(side['probe'].get('status') != 'measured' for side in (a, b)):
        return {**report, 'equality': None, 'passed': False, 'reason': 'comparison inputs unavailable'}
    meta_fields = ['games_sha256', 'teams_sha256', 'trajectory', 'scope', 'python', 'polars', 'threads', 'platform']
    # Compare explicit provenance; no timings are claimed comparable if it differs.
    facts = {'environment_equal': all(a['probe'][k] == b['probe'][k] for k in meta_fields),
             'repeat_stable': all(side['probe']['semantic_passed'] is True for side in (a, b))}
    conditions = evaluate(facts, {k: {'col': k, 'op': '==', 'value': True} for k in facts})
    if not facts['environment_equal']:
        return {**{k: {**v, 'status': 'unmeasured', 'paired': None,
                       'reason': 'environment mismatch'} for k, v in report.items()},
                'equality': None, 'conditions': conditions, 'passed': False}
    import polars as pl
    frames = [pl.read_ipc(side['probe']['arrow']) for side in (a, b)]
    comparison = compare_frames(*frames, evaluate)
    rss_consistency = []
    for side, frame in zip((a, b), frames, strict=True):
        rss = side['rss']
        rss_consistency.append(None if rss.get('status') != 'measured' else
                               all(rss[k] == side['probe'][k] for k in meta_fields) and
                               same_frame(frame, pl.read_ipc(rss['arrow'])))
    if any(v is not True for v in rss_consistency):
        report['rss_peak_bytes'].update(status='unmeasured', paired=None,
                                        reason='RSS worker output or provenance unverified')
    return {**report, 'equality': comparison, 'conditions': conditions, 'rss_result_matches_probe': rss_consistency,
            'passed': comparison['passed'] and all(v is True for v in conditions.values()) and
            all(v is True for v in rss_consistency) and all(v['status'] == 'measured' for v in report.values())}


def main():
    if len(sys.argv) > 1 and sys.argv[1] == '_fixtures':
        prepare_fixtures(Path(sys.argv[2]), Path(sys.argv[3]))
        return 0
    if len(sys.argv) > 1 and sys.argv[1] == '_worker':
        worker(sys.argv[2:])
        return 0
    p = argparse.ArgumentParser(description=__doc__)
    for name in ('before', 'after', 'fixture-source', 'xprobe', 'conditions-provider', 'btk', 'out'):
        p.add_argument('--' + name, type=Path, required=True)
    p.add_argument('--sims', type=int, nargs='+', default=[0, 5])
    p.add_argument('--repeats', type=int, default=5)
    p.add_argument('--scope', choices=['pipeline', 'season_table'], default='pipeline')
    p.add_argument('--threads', type=int, default=1)
    p.add_argument('--timeout', type=int, default=300, help='per subprocess seconds')
    args = p.parse_args()
    if not 1 <= args.repeats <= 100 or min(args.sims) < 0 or len(set(args.sims)) != len(args.sims) or min(args.threads, args.timeout) < 1:
        p.error('invalid repeats/sims/threads/timeout')
    subjects = {'136': (args.before, BEFORE), '142': (args.after, AFTER)}
    fixture_source = verify_checkout(args.fixture_source, FIXTURE_SOURCE)
    subjects = {k: (verify_checkout(root, sha), sha) for k, (root, sha) in subjects.items()}
    xprobe = verify_checkout(args.xprobe, XPROBE)
    pyth = verify_checkout(args.conditions_provider, PYTH)
    btk = verify_checkout(args.btk, BTK)
    meter = btk / 'btklib/nano_resources.py'
    out = args.out.resolve()
    if any(out.is_relative_to(root) for root in [*(v[0] for v in subjects.values()), fixture_source, xprobe, pyth, btk]):
        p.error('output must be outside the frozen checkouts')
    out.mkdir(parents=True, exist_ok=False)
    env = {k: v for k, v in os.environ.items() if k not in ('PYTHONPATH', 'PYTHONHOME', 'PYTHONOPTIMIZE')}
    env.update(PYTHONHASHSEED='0', POLARS_MAX_THREADS=str(args.threads), PYTHONDONTWRITEBYTECODE='1')
    summary = {'schema': 'sakanalytics-season-benchmark/2', 'commits': {k: v[1] for k, v in subjects.items()},
               'fixture_source_sha': FIXTURE_SOURCE, 'xprobe_sha': XPROBE, 'pythdragoras_sha': PYTH, 'btk_sha': BTK, 'scope': args.scope,
               'threads': args.threads, 'hash_seed': 0, 'timing_repeats': args.repeats,
               'sims': args.sims, 'status': 'unmeasured', 'cases': [],
               'measurement_notes': {'wall': 'untraced warmed calls; matched by within-block ordinal; permutation order varies across cases, not repetitions within a case; no startup time',
                                     'python_peak': 'one traced call; peak Python allocations, not cumulative bytes',
                                     'rss': 'BTK largest waited process RSS, fresh untraced worker lifetime; includes imports, input preparation and output serialization; not simultaneous tree RSS',
                                     'budget': 'sys.maxsize is a nonbinding API limit, not an acceptance threshold',
                                     'equality': 'raw full output; no tolerance, no null/nonfinite normalization'}}
    report_path = out / 'comparison.json'
    dump(report_path, summary)
    fixture_status = run_child(['_fixtures', fixture_source, out], env, args.timeout)
    if fixture_status['status'] != 'measured':
        summary['fixture_failure'] = fixture_status
        dump(report_path, summary)
        return 1
    evaluate = import_from(pyth, 'pythlib.conditions').compare_conditions
    probe = import_from(xprobe, 'xprobe')
    summarize = import_from(subjects['136'][0], 'sakanalytics').paired_sample_summary
    fixtures = load(out / 'fixtures.json')
    expected = {
        "one_season": (858, "c2dcec90c9f636ec4f3e0f55ba979ddbe5c59516bddc65c87623e46d0b8cc287"),
        "three_seasons": (2574, "8757d3c5c318f53f9b785400cf4bb6b4960249a04c9ded499bcca8e45e6e298c"),
    }
    if {f["name"]: (f["games_count"], f["games_sha256"]) for f in fixtures} != expected:
        raise ValueError("synthetic input differs from frozen profile #141")
    if any(f["teams_sha256"] != "54f44a27b784a5ed90521e5c5b993a23cf144984ebc0dd67c9873a83e21e4433" for f in fixtures):
        raise ValueError("team metadata differs from frozen profile #141")
    pairs = [('136', '142')]
    for f in fixtures:
        fpath = out / f"{f['name']}.fixture.json"
        dump(fpath, f)
        for sims in args.sims:
            if f['name'] == 'three_seasons' and sims != 0:
                continue
            results = {}
            order = probe.planned_order(tuple(subjects), len(summary['cases']))
            for label in order:
                root, _ = subjects[label]
                results[label] = {}
                for mode in ('probe', 'rss'):
                    prefix = out / f"{f['name']}-sims{sims}-{label}-{mode}"
                    state = run_child(['_worker', root, xprobe, fpath, prefix, args.scope, sims, args.repeats, mode],
                                      env, args.timeout,
                                      meter=meter if mode == 'rss' else None,
                                      receipt=prefix.with_suffix('.btk.json') if mode == 'rss' else None)
                    if state['status'] == 'measured':
                        state.update(load(prefix.with_suffix('.json')))
                        state['arrow'] = str(prefix.with_suffix('.arrow'))
                    results[label][mode] = state
            comparisons = {f'{a}_to_{b}': compare_pair(results[a], results[b], evaluate, summarize, args.repeats) for a, b in pairs}
            summary['cases'].append({'fixture': f, 'sims': sims, 'launch_order': order,
                                     'runs': results, 'comparisons': comparisons})
            dump(report_path, summary)
    summary['status'] = 'complete' if all(c['passed'] for row in summary['cases'] for c in row['comparisons'].values()) else 'failed_or_incomplete'
    dump(report_path, summary)
    print(report_path)
    return 0 if summary['status'] == 'complete' else 1


if __name__ == '__main__':
    raise SystemExit(main())


# This one-shot diagnostic lives only on the experiment branch; never merge it.
def test_fixed_revision_performance_receipt(tmp_path, capsys, record_testsuite_property):
    import pytest
    from sakalib import load_cli_args

    if os.environ.get("GITHUB_ACTIONS") != "true":
        pytest.skip("one-shot GitHub Actions experiment; no network in local regression")
    cli = load_cli_args()
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GCM_INTERACTIVE": "never"}
    def command(*argv, timeout=90, check=True):
        return cli.run_command(cli.Command(tuple(map(str, argv))), env=env,
                               timeout=timeout, check=check)
    def fetch(name, repo, revisions):
        root = tmp_path / name
        command("git", "init", "-q", root)
        command("git", "-C", root, "fetch", "-q", "--depth=1", "--no-tags",
                "https://github.com/myon-bioinformatics/" + repo + ".git", *revisions)
        return root

    sak = fetch("sak-objects", "SakAnalytics", [BEFORE, AFTER])
    roots = {}
    for label, sha in (("before", BEFORE), ("after", AFTER)):
        root = tmp_path / label
        command("git", "-C", sak, "worktree", "add", "-q", "--detach", root, sha)
        roots[label] = root
    roots["fixture-source"] = roots["before"]
    for name, repo, sha in (("xprobe", "xprobe", XPROBE),
                            ("conditions-provider", "PythDRagoras", PYTH),
                            ("btk", "BrowserTestKit", BTK)):
        root = fetch(name, repo, [sha])
        command("git", "-C", root, "checkout", "-q", "--detach", sha)
        roots[name] = root

    output = tmp_path / "performance-receipts"
    argv = [sys.executable, "-P", SCRIPT, "--out", output, "--sims", "0", "20", "200",
            "--repeats", "3", "--timeout", "90", "--threads", "1"]
    for name, root in roots.items():
        argv.extend(("--" + name, root))
    result = command(*argv, timeout=420, check=False)
    path = output / "comparison.json"
    if not path.is_file():
        raise RuntimeError("no diagnostic receipt: " + result.stderr[-4000:])
    report = load(path)
    report["ci"] = {"run_id": os.environ.get("GITHUB_RUN_ID"),
                    "adapter_sha256": digest(SCRIPT),
                    "returncode": result.returncode, "timed_out": result.timed_out,
                    "stderr": result.stderr[-4000:]}
    # Keep the complete receipt in the existing JUnit artifact. A performance
    # or semantic difference is evidence, not a manufactured CI failure.
    record_testsuite_property("fixed_revision_benchmark_json",
                    json.dumps(report, ensure_ascii=False, allow_nan=False))
    with capsys.disabled():
        print("SAK_BENCHMARK_META " + json.dumps(
            {k: v for k, v in report.items() if k != "cases"}, ensure_ascii=False))
        for row in report["cases"]:
            # The raw samples and semantic comparison are also in job logs.
            runs = {}
            for label, modes in row["runs"].items():
                runs[label] = {mode: {k: v for k, v in entry.items()
                                    if k not in ("btk_receipt", "arrow", "resource_probe")}
                               for mode, entry in modes.items()}
            print("SAK_BENCHMARK_CASE " + json.dumps(
                {"fixture": row["fixture"]["name"], "input_sha": row["fixture"]["games_sha256"],
                 "games_count": row["fixture"]["games_count"],
                 "sims": row["sims"], "launch_order": row["launch_order"], "runs": runs,
                 "comparisons": row["comparisons"]}, ensure_ascii=False, allow_nan=False))
    assert report["schema"] == "sakanalytics-season-benchmark/2"
    assert report["commits"] == {"136": BEFORE, "142": AFTER}
    assert report["fixture_source_sha"] == FIXTURE_SOURCE
    assert len(report["cases"]) == 4
    assert report["status"] == "complete", "see the captured comparison receipt"

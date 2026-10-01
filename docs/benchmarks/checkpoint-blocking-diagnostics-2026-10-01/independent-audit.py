#!/usr/bin/env python3
"""Independent read-only audit of the frozen 42-run Tokio blocking matrix."""
import argparse
from collections import defaultdict
import hashlib
import importlib.util
import itertools
import json
import math
from pathlib import Path
import statistics
import shlex
import subprocess

MODES = ('normal', 'diagnostic_off', 'diagnostic_on')
METRICS = ('verified_mib_per_second', 'download_seconds', 'process_seconds', 'cpu_average_cores', 'peak_rss_bytes', 'cpu_total_seconds')
SEGMENTS = ('pre_spawn_ns', 'spawn_to_poll_ns', 'closure_poll_ns', 'closure_end_to_await_ns')
TAIL_NS = 10_000_000


def require(ok, message):
    if not ok: raise ValueError(message)


def sha(raw): return hashlib.sha256(raw).hexdigest()


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f'duplicate JSON key {key}')
        result[key] = value
    return result


def read_json(raw):
    def bad(value): raise ValueError(f'nonfinite JSON {value}')
    return json.loads(raw, object_pairs_hook=unique, parse_constant=bad)


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def stats(values):
    ordered = sorted(values)
    require(bool(ordered), 'empty sample population')
    n = len(ordered)
    return {'count': n, 'sum_ns': sum(values), 'mean_ns': sum(values) / n,
            'p50_ns': statistics.median(ordered), 'p95_ns': ordered[(95 * (n - 1)) // 100],
            'p99_ns': ordered[(99 * (n - 1)) // 100], 'min_ns': ordered[0], 'max_ns': ordered[-1]}


def same(actual, expected, context):
    require(actual == expected, f'{context}: mismatch\nactual={actual!r}\nexpected={expected!r}')


def planned_schedule():
    result = []
    permutations = list(itertools.permutations(MODES))
    for iteration in range(-1, 6):
        kinds = ['v1', 'hybrid'] if iteration <= 0 or iteration % 2 == 0 else ['hybrid', 'v1']
        for kind in kinds:
            result.append({'block': len(result), 'iteration': iteration, 'warmup': iteration < 0,
                           'case': {'kind': kind, 'storage_layout': 'shared', 'tasks': 1,
                                    'mib_per_task': 64, 'piece_kib': 256, 'checkpoint_timing': 'off'},
                           'order': list(permutations[iteration % 6])})
    return result


def production_diff(root):
    raw = subprocess.check_output(['git', 'diff', '--binary', 'HEAD', '--', 'src', 'Cargo.toml', 'Cargo.lock'], cwd=root)
    files = subprocess.check_output(['git', 'ls-files', '--others', '--exclude-standard', '-z', '--', 'src'], cwd=root)
    for name in sorted(filter(None, files.split(b'\0'))):
        p = subprocess.run(['git', 'diff', '--binary', '--no-index', '--', '/dev/null', name.decode()], cwd=root, stdout=subprocess.PIPE)
        require(p.returncode in (0, 1), 'git diff failed')
        raw += p.stdout
    return raw


def independent_summary(rows):
    output = []
    for kind in ['hybrid', 'v1']:
        selected = [r for r in rows if r['kind'] == kind and not r['warmup']]
        variants = {}
        for mode in MODES:
            run = [r for r in selected if r['mode'] == mode]
            require(len(run) == 6, 'wrong formal repetition count')
            metrics = {}
            for field in METRICS:
                values = [r['cpu_user_seconds'] + r['cpu_system_seconds'] if field == 'cpu_total_seconds' else r[field] for r in run]
                metrics[field] = {'min': min(values), 'median': statistics.median(values), 'max': max(values), 'values': values}
            variants[mode] = metrics
        comparisons = []
        blocks = sorted({r['block'] for r in selected})
        for before, after in [('normal', 'diagnostic_off'), ('diagnostic_off', 'diagnostic_on'), ('normal', 'diagnostic_on')]:
            pairs = []
            for block in blocks:
                a = next(r for r in selected if r['block'] == block and r['mode'] == before)
                b = next(r for r in selected if r['block'] == block and r['mode'] == after)
                pairs.append({'block': block, 'iteration': a['iteration'], 'order': a['order'],
                              'before_artifact': a['artifact_directory'], 'after_artifact': b['artifact_directory'],
                              'throughput_change_percent': (b['verified_mib_per_second'] / a['verified_mib_per_second'] - 1) * 100})
            changes = [p['throughput_change_percent'] for p in pairs]
            comparisons.append({'before': before, 'after': after, 'pairs': pairs,
                                'paired_change_median_percent': statistics.median(changes),
                                'median_ratio_change_percent': (variants[after]['verified_mib_per_second']['median'] / variants[before]['verified_mib_per_second']['median'] - 1) * 100,
                                'regressed_pairs': sum(v < 0 for v in changes)})
        case = {key: selected[0][key] for key in ('kind', 'storage_layout', 'tasks', 'mib_per_task', 'piece_kib', 'checkpoint_timing')}
        output.append({'case': case, 'variants': variants, 'comparisons': comparisons})
    return output


def validate_build_binding(build, metadata, repo, read):
    same(build['schema_version'], 1, 'build manifest schema')
    same(Path(build['source_root']).resolve(), repo, 'build source root')
    same(set(build['builds']), {'normal', 'diagnostic'}, 'build variants')
    ambient = build['ambient_build_environment']
    expected_ambient = {'RUSTFLAGS', 'CARGO_ENCODED_RUSTFLAGS', 'CARGO_PROFILE_RELEASE_OPT_LEVEL',
                        'CARGO_BUILD_TARGET', 'CARGO_TARGET_DIR'}
    same(set(ambient), expected_ambient, 'ambient build inputs')
    require(all(value is None for value in ambient.values()), 'unexpected ambient build override')
    script = build['build_script']
    same(sha(script.encode()), build['build_script_sha256'], 'frozen build script SHA')
    require('export CARGO_INCREMENTAL=0' in script.splitlines(), 'missing incremental setting')
    source_heads = set()
    for name, modes in [('normal', ['normal']), ('diagnostic', ['diagnostic_off', 'diagnostic_on'])]:
        item = build['builds'][name]
        feature = [] if name == 'normal' else ['checkpoint-blocking-diagnostics']
        rustflags = None if name == 'normal' else '--cfg tokio_unstable'
        same(item['features'], feature, f'{name} features')
        same(item['rustflags'], rustflags, f'{name} RUSTFLAGS')
        same(item['profile'], 'release', f'{name} profile')
        same(item['cargo_incremental'], '0', f'{name} incremental')
        command = ['cargo', 'build', '--release', '--locked', '--offline']
        if feature: command += ['--features', feature[0]]
        command += ['--example', 'download_baseline']
        same(item['command'], command, f'{name} build command')
        for mode in modes:
            same(metadata['provenance'][mode], item['fingerprint'], f'{mode} manifest fingerprint binding')
        source_heads.add(item['fingerprint']['git_head'])
        same(Path(item['fingerprint']['source_root']).resolve(), repo, f'{name} fingerprint source')
        log = read(item['build_log_path'])
        same(sha(log), item['build_log_sha256'], f'{name} build log SHA')
        require(b'`release` profile' in log and b'error:' not in log, f'{name} build log is not successful release output')
        matching_lines = []
        for line in script.splitlines():
            tokens = shlex.split(line)
            if 'cargo' not in tokens or '>' not in tokens: continue
            pos = tokens.index('cargo'); redirect = tokens.index('>')
            if tokens[pos:redirect] != command: continue
            if Path(tokens[redirect + 1]).resolve() != Path(item['build_log_path']).resolve(): continue
            matching_lines.append(tokens[:pos])
        same(len(matching_lines), 1, f'{name} command/log binding in build script')
        environment = dict(token.split('=', 1) for token in matching_lines[0])
        if name == 'normal':
            same(item['target_dir'], 'target', 'normal target directory')
            same(environment, {}, 'normal build must not enable diagnostic cfg')
        else:
            same(environment, {'CARGO_TARGET_DIR': item['target_dir'], 'RUSTFLAGS': rustflags},
                 'diagnostic build environment')
    same(source_heads, {build['source_head']}, 'common build source head')
    same(build['rustc_verbose'].splitlines()[0], metadata['rustc'], 'build/runtime rustc version')


def audit(root, repo, build_manifest=None):
    root, repo = root.resolve(strict=True), repo.resolve(strict=True)
    snapshots = {}
    def read(path):
        path = Path(path).resolve(strict=True)
        raw = path.read_bytes()
        value = sha(raw)
        require(path not in snapshots or snapshots[path] == value, f'{path} changed')
        snapshots[path] = value
        return raw
    metadata = read_json(read(root / 'metadata.json'))
    rows = [read_json(line) for line in read(root / 'results.jsonl').splitlines() if line.strip()]
    reported = read_json(read(root / 'summary.json'))
    require(not (root / 'failure.json').exists(), 'matrix has failure artifact')
    same(metadata['schedule'], planned_schedule(), 'metadata schedule')
    same(metadata['warmups_per_case_per_mode'], 1, 'warmups')
    same(metadata['formal_blocks_per_case'], 6, 'formal blocks')
    same(metadata['checkpoint_timing'], 'off', 'checkpoint timing')
    same(len(rows), 42, 'all rows')
    tools = metadata['tools']
    for path, expected in tools.items(): same(sha(read(path)), expected, f'tool fingerprint {path}')
    baseline = load('audit_baseline', repo / 'tools/download-baseline/run.py')
    validator = load('audit_trace_validator', repo / 'tools/download-baseline/blocking_trace.py')
    for module in (baseline, validator):
        path = Path(module.__file__).resolve()
        require(str(path) in tools, f'unfrozen audit dependency {path}')
    provenance = metadata['provenance']
    same(set(provenance), set(MODES), 'provenance modes')
    live_diff = production_diff(repo)
    live_head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip()
    harness = hashlib.sha256()
    for path in sorted([repo / 'examples/download_baseline.rs', *(repo / 'examples/download_baseline').glob('*.rs')]):
        harness.update(str(path.relative_to(repo)).encode() + b'\0' + read(path))
    for mode, fp in provenance.items():
        same(Path(fp['source_root']).resolve(), repo, 'source root')
        same(fp['git_head'], live_head, 'live git head')
        same(fp['production_dirty'], bool(live_diff), 'dirty status')
        same(sha(read(root / (mode + '.production.diff'))), fp['production_diff_sha256'], 'archived production diff')
        same(sha(live_diff), fp['production_diff_sha256'], 'live production diff')
        same(sha(read(fp['binary'])), fp['binary_sha256'], 'binary fingerprint')
        same(fp['harness_sha256'], harness.hexdigest(), 'harness fingerprint')
        same(fp['source_runner_sha256'], sha(read(repo / 'tools/download-baseline/run.py')), 'source runner')
    same(provenance['diagnostic_off'], provenance['diagnostic_on'], 'same diagnostic binary/source')
    require(provenance['normal']['binary_sha256'] != provenance['diagnostic_on']['binary_sha256'], 'distinct builds required')
    require(build_manifest is not None, 'frozen build manifest is required')
    build = read_json(read(build_manifest))
    validate_build_binding(build, metadata, repo, read)
    traces, tails = [], {False: [], True: []}
    events_by_group = defaultdict(list)
    artifact_paths = set()
    for ordinal, row in enumerate(rows):
        block = metadata['schedule'][ordinal // 3]
        mode = block['order'][ordinal % 3]
        for key, value in {**block['case'], **{k: block[k] for k in ('block', 'iteration', 'warmup', 'order')}, 'mode': mode, 'status': 'success'}.items():
            same(row[key], value, f'row{ordinal} {key}')
        artifact = (root / row['artifact_directory']).resolve(strict=True)
        artifact.relative_to(root)
        require(artifact not in artifact_paths, 'duplicate/aliased artifact')
        artifact_paths.add(artifact)
        expected_raw = {'command.json', 'stdout.jsonl', 'stderr.log'} | ({'blocking.json'} if mode == 'diagnostic_on' else set())
        same(set(row['raw_sha256']), expected_raw, 'raw hash coverage')
        for name, expected in row['raw_sha256'].items(): same(sha(read(artifact / name)), expected, f'{artifact}/{name} hash')
        command = read_json(read(artifact / 'command.json'))
        expected_command = [provenance[mode]['binary'], '--kind', row['kind'], '--tasks', '1', '--mib', '64', '--piece-kib', '256', '--storage-layout', 'shared', '--checkpoint-timing', 'off']
        if mode == 'diagnostic_on': expected_command += ['--checkpoint-trace', str(artifact / 'blocking.json')]
        # /tmp and /private/tmp are valid spellings of the same trace path.
        same(command[:len(expected_command) - (1 if mode == 'diagnostic_on' else 0)], expected_command[:len(expected_command) - (1 if mode == 'diagnostic_on' else 0)], 'executed command')
        if mode == 'diagnostic_on': same(Path(command[-1]).resolve(), artifact / 'blocking.json', 'capture output path')
        fixture = baseline.load_fixture(artifact / 'stdout.jsonl', row['kind'], 1, 64, 256, 'shared', 'off')
        for key, value in fixture.items(): same(row[key], value, f'fixture {key}')
        # Derive throughput directly as well, rather than trusting saved aggregates.
        same(row['verified_mib_per_second'], row['total_verified_bytes'] / 1048576 / row['download_seconds'], 'throughput')
        text = read(artifact / 'stderr.log').decode()
        require('rbittorrent::checkpoint_timing:' not in text, 'DEBUG checkpoints in off sample')
        metrics = baseline.session_metrics(text)
        metrics.update(baseline.checkpoint_metrics(text, row['kind'], {t['task_id'] for t in fixture['task_results']}, False))
        for key, value in metrics.items(): same(row[key], value, f'session/checkpoint metric {key}')
        same(metrics['failed_sessions'], 0, 'failed sessions')
        same(metrics['committed_bytes'], row['total_verified_bytes'], 'committed payload')
        for key in ('cpu_user_seconds', 'cpu_system_seconds', 'cpu_average_cores', 'process_seconds', 'peak_rss_bytes'):
            value = row[key]
            require(type(value) in (int, float) and math.isfinite(value) and value >= 0, 'invalid recorded resource metric')
        require(row['process_seconds'] > 0, 'zero process duration')
        same(row['cpu_average_cores'], (row['cpu_user_seconds'] + row['cpu_system_seconds']) / row['process_seconds'], 'CPU cores arithmetic')
        if mode != 'diagnostic_on':
            require(not (artifact / 'blocking.json').exists() and row['trace_summary_file'] is None, 'capture in disabled mode')
            continue
        same(row['trace_summary_file'], 'trace-summary.json', 'trace summary path')
        checked = validator.load_trace(artifact / 'blocking.json', fixture)
        same(read_json(read(artifact / 'trace-summary.json')), checked, 'saved strict trace summary')
        capture = read_json(read(artifact / 'blocking.json'))
        run_events = []
        for phase in capture['phases']:
            child = phase['blocking_children'][0]
            start, end = phase['start_ns'], phase['await_completed_ns']
            derived = {'pre_spawn_ns': child['created_ns'] - start,
                       'spawn_to_poll_ns': child['first_enter_ns'] - child['created_ns'],
                       'closure_poll_ns': child['first_exit_ns'] - child['first_enter_ns'],
                       'closure_end_to_await_ns': end - child['first_exit_ns']}
            same(child['derived'], derived, 'independent lifecycle partition')
            same(sum(derived.values()), end - start, 'partition conservation')
            event = {'artifact_directory': row['artifact_directory'], 'kind': row['kind'], 'block': row['block'],
                     'iteration': row['iteration'], 'warmup': row['warmup'], 'phase_id': phase['phase_id'],
                     'write_id': phase['write_id'], 'task_id': phase['task_id'], 'role': phase['role'], 'phase': phase['phase'],
                     'start_ns': start, 'await_completed_ns': end, 'phase_elapsed_ns': end - start,
                     'span_id': child['span_id'], 'tokio_task_id': child['tokio_task_id'], 'function': child['function'], **derived}
            run_events.append(event)
            events_by_group[row['warmup'], row['kind'], phase['role'], phase['phase']].append(event)
            if end - start >= TAIL_NS: tails[row['warmup']].append(event)
        distributions = {}
        for operation in ('sync_data', 'rename'):
            population = [e for e in run_events if e['phase'] == operation]
            distributions[operation] = {field: stats([e[field] for e in population]) for field in ('phase_elapsed_ns', *SEGMENTS)}
            same(distributions[operation], checked['by_phase'][operation]['distributions'], 'independent trace distribution')
        traces.append({'artifact_directory': row['artifact_directory'], 'kind': row['kind'], 'iteration': row['iteration'],
                       'warmup': row['warmup'], 'phase_count': len(run_events), 'distributions': distributions,
                       'tail_count': sum(e['phase_elapsed_ns'] >= TAIL_NS for e in run_events)})
    calculated = independent_summary(rows)
    expected_summary = {'status': 'success', 'samples': 42, 'warmup_samples': 6,
                        'verified_bytes': sum(r['total_verified_bytes'] for r in rows), 'cases': calculated}
    same(reported, expected_summary, 'independently recomputed matrix summary')
    grouped = []
    for (warmup, kind, role, operation), events in sorted(events_by_group.items()):
        grouped.append({'warmup': warmup, 'kind': kind, 'role': role, 'phase': operation, 'events': len(events),
                        'distributions': {field: stats([e[field] for e in events]) for field in ('phase_elapsed_ns', *SEGMENTS)},
                        'top_events_by_segment': {field: sorted(events, key=lambda e:e[field], reverse=True)[:8] for field in ('phase_elapsed_ns', *SEGMENTS)}})
    resource_pairs = []
    for case in calculated:
        kind = case['case']['kind']
        for block in sorted({r['block'] for r in rows if r['kind'] == kind and not r['warmup']}):
            by_mode = {r['mode']:r for r in rows if r['block'] == block}
            for before, after in [('normal','diagnostic_off'), ('diagnostic_off','diagnostic_on'), ('normal','diagnostic_on')]:
                a,b=by_mode[before],by_mode[after]
                resource_pairs.append({'kind':kind,'block':block,'iteration':a['iteration'],'order':a['order'],'before':before,'after':after,
                                       'deltas':{field:(b['cpu_user_seconds']+b['cpu_system_seconds']-a['cpu_user_seconds']-a['cpu_system_seconds'] if field=='cpu_total_seconds' else b[field]-a[field]) for field in METRICS}})
    for path, expected in snapshots.items():same(sha(path.read_bytes()),expected,f'{path} changed during audit')
    return {'audit_schema':1,'status':'passed','root':str(root),'auditor_sha256':sha(Path(__file__).read_bytes()),
            'file_sha256':{str(k):v for k,v in snapshots.items()},'build_manifest':build,
            'source_provenance':provenance,'recomputed_summary':expected_summary,'resource_pair_deltas':resource_pairs,
            'trace_runs':traces,'phase_groups':grouped,'formal_tail_phases':tails[False],'warmup_tail_phases':tails[True],
            'methods':{'tail':'all individual phase_elapsed_ns >= 10000000; warmups separate; no selective filtering',
                       'quantiles':'actual individual durations; median P50; floor(p*(N-1)) P95/P99; pooled groups explicitly combine 6 formal or 1 warmup runs',
                       'segments':'independently subtract raw timestamps, first enter/exit only; exclude second drop interval from closure_poll; not pure syscall time',
                       'resources':'OS wait4 inputs exist only in results rows; audit rechecks arithmetic and summaries, cannot independently resample original CPU/RSS from logs',
                       'source':'hash live binary/source/tools and archived diffs; source-to-binary association remains build-manifest/compile-log evidence, not proven from executable hashes alone',
                       'overlap':'parent phase_elapsed equals four segments; do not add parent again or interpret concurrent sums as wall fractions',
                       'mode':'normal vs diagnostic_off is compiled-feature/build effect; diagnostic_off vs diagnostic_on is capture effect in this experiment, not causal OS attribution'}}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root',type=Path)
    parser.add_argument('--repo',type=Path,default=Path('/home/user/rbittorrent'))
    parser.add_argument('--build-manifest',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    require(not args.output.exists(),'refusing to overwrite audit evidence')
    output=audit(args.root,args.repo,args.build_manifest)
    with args.output.open('x') as stream:json.dump(output,stream,indent=2,ensure_ascii=False,allow_nan=False);stream.write('\n')
    print(f'passed: 42 runs, {len(output["formal_tail_phases"])} formal tail phases; {args.output}')


if __name__=='__main__':main()

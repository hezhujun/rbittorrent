#!/usr/bin/env python3
"""Balanced normal/diagnostic-off/diagnostic-on release trials, with raw evidence."""
import argparse
import hashlib
import importlib.util
import itertools
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys

HERE = Path(__file__).resolve().parent
MODES = ('normal', 'diagnostic_off', 'diagnostic_on')
ORDERS = tuple(itertools.permutations(MODES))

def module(name, file):
    spec = importlib.util.spec_from_file_location(name, file)
    obj = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(obj)
    return obj


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path, value):
    with path.open('x') as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write('\n')


def append(path, value):
    with path.open('a') as stream:
        stream.write(json.dumps(value, sort_keys=True, allow_nan=False) + '\n')


def schedule(cases, warmups, repetitions):
    if not cases or warmups < 0 or repetitions < 6 or repetitions % 6:
        raise ValueError('need cases, nonnegative warmups, positive multiple-of-six repetitions')
    block = 0
    for iteration in range(-warmups, repetitions):
        offset = max(iteration, 0) % len(cases)
        for case in cases[offset:] + cases[:offset]:
            yield {'block': block, 'iteration': iteration, 'warmup': iteration < 0,
                   'case': dict(case), 'order': list(ORDERS[iteration % len(ORDERS)])}
            block += 1


def summarize(records):
    cases = {}
    for row in records:
        if not row['warmup']:
            cases.setdefault((row['kind'], row['storage_layout'], row['tasks'], row['mib_per_task'], row['piece_kib'], row['checkpoint_timing']), []).append(row)
    output = []
    for key, rows in sorted(cases.items()):
        by_mode = {mode: [row for row in rows if row['mode'] == mode] for mode in MODES}
        variants = {}
        for mode, selected in by_mode.items():
            metrics = {field: [r[field] for r in selected] for field in ('verified_mib_per_second','download_seconds','process_seconds','cpu_average_cores','peak_rss_bytes')}
            metrics['cpu_total_seconds'] = [r['cpu_user_seconds'] + r['cpu_system_seconds'] for r in selected]
            variants[mode] = {field: {'min': min(values), 'median': statistics.median(values), 'max': max(values), 'values': values} for field, values in metrics.items()}
        blocks = {}
        for row in rows:
            mode_rows = blocks.setdefault(row['block'], {})
            if row['mode'] in mode_rows:
                raise ValueError('duplicate mode in formal block')
            mode_rows[row['mode']] = row
        comparisons = []
        for before, after in [('normal','diagnostic_off'), ('diagnostic_off','diagnostic_on'), ('normal','diagnostic_on')]:
            pairs = []
            for block, modes in sorted(blocks.items()):
                if set(modes) != set(MODES):
                    raise ValueError('incomplete formal block')
                a, b = modes[before], modes[after]
                pairs.append({'block': block, 'iteration': a['iteration'], 'order': a['order'], 'before_artifact': a['artifact_directory'], 'after_artifact': b['artifact_directory'], 'throughput_change_percent': (b['verified_mib_per_second']/a['verified_mib_per_second']-1)*100})
            changes = [p['throughput_change_percent'] for p in pairs]
            comparisons.append({'before': before, 'after': after, 'pairs': pairs, 'paired_change_median_percent': statistics.median(changes), 'median_ratio_change_percent': (variants[after]['verified_mib_per_second']['median']/variants[before]['verified_mib_per_second']['median']-1)*100, 'regressed_pairs': sum(v<0 for v in changes)})
        output.append({'case': dict(zip(('kind','storage_layout','tasks','mib_per_task','piece_kib','checkpoint_timing'),key)), 'variants': variants, 'comparisons': comparisons})
    return output


def execute(args, baseline, trace, comparison):
    args.output.mkdir(parents=True, exist_ok=False)
    modes = {'normal': args.normal_binary, 'diagnostic_off': args.diagnostic_binary, 'diagnostic_on': args.diagnostic_binary}
    provenance = {}
    for mode, binary in modes.items():
        fp, diff = comparison.source_fingerprint(args.source_root, binary)
        provenance[mode] = fp
        (args.output / (mode + '.production.diff')).write_bytes(diff)
    cases = [{'kind': kind, 'storage_layout': 'shared', 'tasks': 1, 'mib_per_task': args.mib, 'piece_kib': args.piece_kib, 'checkpoint_timing': args.checkpoint_timing} for kind in args.kinds]
    plans = list(schedule(cases, args.warmups, args.repetitions))
    tool_paths = [Path(__file__).resolve(), Path(baseline.__file__).resolve(), Path(trace.__file__).resolve(), Path(comparison.__file__).resolve()]
    tool_hashes = {str(p): digest(p) for p in tool_paths}
    metadata = {'schema_version': 1, 'comparison': 'same source: normal build, diagnostic build without capture, diagnostic build with capture; not a fix comparison', 'provenance': provenance, 'build_binding': 'caller-declared build inputs; compile logs and frozen binary hashes must be retained separately', 'tools': tool_hashes, 'schedule': plans, 'warmups_per_case_per_mode': args.warmups, 'formal_blocks_per_case': args.repetitions, 'command': sys.argv, 'platform': platform.platform(), 'machine': platform.machine(), 'logical_cpus': os.cpu_count(), 'rustc': subprocess.check_output(['rustc','--version'],text=True).strip(), 'python': sys.version.split()[0], 'working_directory': os.getcwd(), 'tokio_worker_threads_override': os.environ.get('TOKIO_WORKER_THREADS'), 'scratch_tmpdir': os.environ.get('TMPDIR'), 'checkpoint_timing': args.checkpoint_timing, 'timeout_per_run_seconds': args.timeout, 'cache_policy': 'fresh fixture per process; no cache eviction', 'trace_export_scope': 'export after download; included in whole-process CPU/RSS/time but not download_seconds', 'latency_rule': 'individual sync_data or rename await >= 10000000 ns is descriptive tail tag; retain all phases; not an acceptance threshold', 'limitations': ['capture can change scheduling and timing; observation overhead measured here is environment-specific', 'compiled feature effects are separate from enabling capture', 'blocking poll includes filesystem/kernel/runtime and observer work; not isolated syscall/device time', 'spawn-to-poll includes submission/queue/scheduling; post-poll includes cleanup/notification/resume']}
    write_json(args.output/'metadata.json', metadata)
    records = []
    active = None
    try:
        for plan in plans:
            for mode in plan['order']:
                case = plan['case']
                directory = args.output / f'{len(records):03d}-{mode}-{case["kind"]}'
                directory.mkdir()
                command = [str(modes[mode]), '--kind',case['kind'],'--tasks','1','--mib',str(args.mib),'--piece-kib',str(args.piece_kib),'--storage-layout','shared','--checkpoint-timing',args.checkpoint_timing]
                capture = directory/'blocking.json'
                if mode == 'diagnostic_on':
                    command.extend(['--checkpoint-trace',str(capture)])
                write_json(directory/'command.json',command)
                active = {**plan['case'], **{k:plan[k] for k in ('block','iteration','warmup','order')}, 'mode':mode,'artifact_directory':directory.name}
                resources = baseline.run_child(command,directory,args.timeout,args.checkpoint_timing=='on')
                fixture = baseline.load_fixture(directory/'stdout.jsonl',case['kind'],1,args.mib,args.piece_kib,'shared',args.checkpoint_timing)
                log = (directory/'stderr.log').read_text()
                metrics = baseline.session_metrics(log)
                metrics.update(baseline.checkpoint_metrics(log,case['kind'],{t['task_id'] for t in fixture['task_results']},args.checkpoint_timing=='on'))
                if metrics['failed_sessions'] or metrics['committed_bytes'] != fixture['total_verified_bytes']:
                    raise ValueError('failed session or committed/verified byte mismatch')
                if args.checkpoint_timing=='off' and 'rbittorrent::checkpoint_timing:' in log:
                    raise ValueError('unexpected checkpoint DEBUG output in off run')
                trace_summary = trace.load_trace(capture,fixture) if mode=='diagnostic_on' else None
                if mode!='diagnostic_on' and capture.exists():
                    raise ValueError('unexpected capture in disabled mode')
                if trace_summary is not None:
                    write_json(directory/'trace-summary.json',trace_summary)
                raw_hashes = {p.name:digest(p) for p in [directory/'command.json',directory/'stdout.jsonl',directory/'stderr.log']}
                if capture.exists():raw_hashes['blocking.json']=digest(capture)
                row = {**active, 'status':'success',**fixture,**resources,**metrics,'raw_sha256':raw_hashes,'trace_summary_file':'trace-summary.json' if trace_summary is not None else None}
                records.append(row);append(args.output/'results.jsonl',row)
        for mode,binary in modes.items():
            actual,_=comparison.source_fingerprint(args.source_root,binary)
            if actual != provenance[mode]:raise ValueError('source/binary changed during measurement')
        if any(digest(p)!=tool_hashes[str(p)] for p in tool_paths):raise ValueError('tool changed during measurement')
        write_json(args.output/'summary.json',{'status':'success','samples':len(records),'warmup_samples':sum(r['warmup'] for r in records),'verified_bytes':sum(r['total_verified_bytes'] for r in records),'cases':summarize(records)})
    except BaseException as error:
        failure={'status':'failed','error_type':type(error).__name__,'error':str(error),'sample':active,'successful_samples':len(records)}
        write_json(args.output/'failure.json',failure)
        if active is not None:append(args.output/'results.jsonl',{**active,'status':'failed','error_type':type(error).__name__,'error':str(error)})
        raise


def parse_args(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for flag in ('normal-binary','diagnostic-binary','source-root','output'):p.add_argument('--'+flag,type=Path,required=True)
    p.add_argument('--kinds',default='v1,hybrid');p.add_argument('--mib',type=int,default=64);p.add_argument('--piece-kib',type=int,default=256)
    p.add_argument('--checkpoint-timing',choices=('on','off'),default='off');p.add_argument('--warmups',type=int,default=1);p.add_argument('--repetitions',type=int,default=6);p.add_argument('--timeout',type=float,default=300)
    a=p.parse_args(argv);a.kinds=a.kinds.split(',')
    if not a.kinds or len(set(a.kinds))!=len(a.kinds) or any(k not in ('v1','hybrid') for k in a.kinds):p.error('distinct v1/hybrid kinds required')
    if a.mib<=0 or a.mib>4096 or a.piece_kib<16 or a.piece_kib>16384 or a.piece_kib&(a.piece_kib-1) or a.warmups<0 or a.repetitions<6 or a.repetitions%6 or not math.isfinite(a.timeout) or a.timeout<=0:p.error('invalid capacity, balanced repetitions or timeout')
    if platform.system() not in ('Darwin','Linux') or not hasattr(os,'wait4'):p.error('requires Darwin/Linux resource accounting')
    a.normal_binary=a.normal_binary.resolve(strict=True);a.diagnostic_binary=a.diagnostic_binary.resolve(strict=True);a.source_root=a.source_root.resolve(strict=True);a.output=a.output.resolve()
    if a.normal_binary==a.diagnostic_binary:p.error('normal and diagnostic must be separate builds')
    return a


def main():
    baseline=module('blocking_baseline',HERE/'run.py');trace=module('blocking_trace',HERE/'blocking_trace.py');comparison=module('blocking_comparison',HERE/'compare.py')
    baseline.install_signal_handlers();execute(parse_args(),baseline,trace,comparison)

if __name__=='__main__':main()

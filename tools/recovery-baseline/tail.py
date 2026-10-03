#!/usr/bin/env python3
"""Reparse one frozen recovery matrix; describe tails only from the same run."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import statistics
import sys

spec = importlib.util.spec_from_file_location('recovery_tail_runner', Path(__file__).with_name('run.py'))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def slow_sample(elapsed_ns, median_ns):
    return elapsed_ns >= 1.5 * median_ns and elapsed_ns - median_ns >= 10_000_000


def decomposition(row):
    event = row['recovery_event']
    if event is None:
        return None
    main = {key: event[key] for key in runner.PHASES}
    if event['schema'] >= 2:
        main['pipeline_ns'] = event['pipeline_ns']
    return {
        'event_schema': event['schema'], 'event_elapsed_ns': event['elapsed_ns'],
        'read_mode': event.get('read_mode'),
        'read_work_scope': ('blocking_worker_wall' if event.get('read_mode') == 'blocking_piece' else 'async_await_wall') if event.get('pipeline') else None,
        'outer_minus_event_ns': row['elapsed_ns'] - event['elapsed_ns'],
        'exclusive_main_ns': main,
        'exclusive_main_fraction': {key: value / event['elapsed_ns'] for key, value in main.items()},
        'overlapping_read_work_ns': {key: event[key] for key in runner.WORK_PHASES if key != 'work_hash_ns'} if event['schema'] >= 2 else None,
        'overlapping_read_lifecycle': {key: event[key] for key in runner.READ_FIELDS} if event['schema'] == 4 else None,
        'overlapping_hash_lifecycle': {key: event[key] for key in (*runner.HASH_FIELDS, 'work_hash_ns')} if event['schema'] >= 3 else None,
    }


class Evidence:
    def __init__(self, directory):
        self.directory = directory
        self.hashes = {}

    def path(self, relative):
        name = Path(relative)
        require(not name.is_absolute() and '..' not in name.parts, 'unsafe evidence path')
        path = self.directory / name
        require(path.is_file() and path.resolve() == path, 'missing or noncanonical regular evidence: ' + str(path))
        self.hashes[str(name)] = runner.digest(path)
        return path

    def text(self, relative):
        return self.path(relative).read_text()

    def json(self, relative):
        return runner.strict_json(self.text(relative))


def check_provenance(metadata, evidence):
    proofs = metadata['provenance']
    require(set(proofs) == {'before', 'after'}, 'both provenance variants required')
    for variant, proof in proofs.items():
        files = proof['source_files']
        require(files and 'examples/recovery_baseline.rs' in files, 'missing harness source')
        for name, sha in files.items():
            require(isinstance(sha, str) and re.fullmatch('[0-9a-f]{64}', sha), 'invalid source SHA')
            relative = Path(name)
            require(not relative.is_absolute() and '..' not in relative.parts, 'unsafe source path')
            require(runner.digest(Path(proof['source_root']) / relative) == sha, 'live/archived source file SHA differs: ' + name)
        expected = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
        require(expected == proof['source_sha256'], 'source aggregate SHA differs')
        require(runner.digest(proof['binary']) == proof['binary_sha256'], 'binary SHA differs')
        require(runner.digest(evidence.path(variant + '-source.diff')) == proof['tracked_diff_sha256'], 'source diff SHA differs')
    runner.validate_binary_provenance(metadata['comparison'], proofs)
    harness = lambda proof: {key: sha for key, sha in proof['source_files'].items() if key.startswith('examples/recovery_baseline')}
    require(harness(proofs['before']) == harness(proofs['after']), 'harness differs between variants')
    if metadata['comparison'] == 'timing':
        require(proofs['before'] == proofs['after'], 'timing comparison must use identical source/binary provenance')


def check_retention(evidence, sample, fixture, discarded, cache_mode="warm"):
    manifest = evidence.json(sample + '/fixture/fixture.json')
    for name in ('root', 'kind', 'layout', 'condition', 'mib', 'piece_kib', 'identity', 'source_sha256', 'expected_valid'):
        require(manifest[name] == fixture[name], 'fixture manifest differs from verified raw stages: ' + name)
    require(runner.digest(evidence.path(sample + '/fixture/source.torrent')) == fixture['source_sha256'], 'torrent SHA differs')
    payloads = manifest['payloads']
    count = 1 if fixture['layout'] == 'single' else 2
    lengths = [fixture['payload_bytes']] if count == 1 else [fixture['payload_bytes'] // 2 + 123, fixture['payload_bytes'] - (fixture['payload_bytes'] // 2 + 123)]
    require(len(payloads) == count, 'payload count differs')
    expected = []
    for index, payload in enumerate(payloads):
        base = 'download' if fixture['kind'] == 'v2' or fixture['kind'] == 'v1' and fixture['layout'] == 'single' else 'download/bundle'
        relative = f'{base}/file-{index}.bin'
        missing = fixture['condition'] == 'missing' and index == 0
        require(payload['relative_path'] == relative and type(payload['length']) is int and payload['length'] == lengths[index], 'unexpected payload geometry/path')
        require(payload['sha256'] is None if missing else isinstance(payload['sha256'], str) and re.fullmatch('[0-9a-f]{64}', payload['sha256']), 'invalid payload SHA')
        path = evidence.directory / sample / 'fixture' / relative
        if discarded or missing:
            require(not path.exists() and not path.is_symlink(), 'discarded/missing payload still exists')
        else:
            require(path.is_file() and path.resolve() == path and path.stat().st_size == payload['length'], 'retained payload geometry differs')
            require(runner.digest(path) == payload['sha256'], 'retained payload SHA differs')
        expected.append(dict(payload, action='already_missing' if missing else 'unlink'))
    payload_paths = {payload['relative_path'] for payload in payloads}
    fixture_evidence = set()
    fixture_root = evidence.directory / sample / 'fixture'
    for path in fixture_root.rglob('*'):
        require(not path.is_symlink() and (path.is_file() or path.is_dir()), 'noncanonical fixture evidence')
        relative = str(path.relative_to(fixture_root))
        if path.is_file() and relative not in payload_paths:
            fixture_evidence.add('fixture/' + relative)
            evidence.path(sample + '/fixture/' + relative)
    if discarded:
        retention = evidence.json(sample + '/payload-retention.json')
        require(retention['schema_version'] == 1 and retention['status'] == 'complete', 'incomplete payload cleanup')
        require(retention['sample_directory'] == str(evidence.directory / sample) and retention['fixture_root'] == fixture['root'], 'retention path mismatch')
        require(retention['payloads'] == expected, 'retention payload list differs')
        require(retention['deleted'] == [p['relative_path'] for p in expected if p['action'] == 'unlink'], 'retention deletion list differs')
        hashes = retention['retained_evidence_sha256']
        require({name for name in hashes if name.startswith('fixture/')} == fixture_evidence, 'retention fixture evidence inventory differs')
        required = {'fixture/fixture.json', 'fixture/source.torrent'} | {f'{stage}/{name}' for stage in ('prepare','run','verify') for name in ('command.json','resources.json','stdout.jsonl','stderr.log')}
        if cache_mode == 'cold':
            required.add('cache-preparation.json')
        require(required <= hashes.keys(), 'retention missing required evidence SHA')
        for name, sha in hashes.items():
            require(runner.digest(evidence.path(sample + '/' + name)) == sha, 'retention evidence SHA differs: ' + name)


def check_cache(evidence, sample, metadata, fixture, cached):
    mode = metadata.get('cache_mode', 'warm')
    require(mode in runner.CACHE_CONDITIONS and metadata.get('cache_condition') == runner.CACHE_CONDITIONS[mode], 'unknown or mixed cache condition')
    cache_path = sample + '/cache-preparation.json'
    if mode == 'warm':
        require(not (evidence.directory / cache_path).exists(), 'warm sample carries cold preparation evidence')
        return {} if 'cache_mode' not in metadata else dict(cache_mode='warm', cache_preparation_sha256=None, cache_run_requested_monotonic_ns=None)
    require(metadata.get('system') == 'Linux', 'cold metadata must declare Linux')
    receipt = evidence.json(cache_path)
    sha = evidence.hashes[cache_path]
    require(cached.get('cache_preparation_sha256') == sha, 'cache receipt SHA differs from recorded sample')
    require(receipt['schema_version'] == 1 and type(receipt['schema_version']) is int and receipt['mode'] == 'cold' and receipt['method'] == runner.CACHE_METHOD and receipt['status'] == 'complete' and 'error' not in receipt, 'cold preparation was not successful')
    require(receipt['fixture_root'] == fixture['root'] and receipt['source_sha256'] == fixture['source_sha256'], 'cache fixture/source binding differs')
    manifest_path = sample + '/fixture/fixture.json'
    manifest = evidence.json(manifest_path)
    require(receipt['fixture_manifest_sha256'] == evidence.hashes[manifest_path], 'cache manifest SHA differs')
    expected = runner.cache_payloads(fixture, manifest)
    require(isinstance(receipt['payloads'], list) and len(receipt['payloads']) == len(expected), 'cache payload inventory differs')
    page_size = runner.integer(receipt['page_size'], 'page_size', 1)
    require(page_size & (page_size - 1) == 0, 'cache page size is not a power of two')
    started = runner.integer(receipt['started_monotonic_ns'], 'cache start', 1)
    completed = runner.integer(receipt['completed_monotonic_ns'], 'cache completion', started)
    requested = runner.integer(cached['cache_run_requested_monotonic_ns'], 'run request', completed)
    observations = []; advices = []
    nullable = ('stat', 'before', 'after', 'advice_length', 'fsync_completed_monotonic_ns', 'advice_completed_monotonic_ns')
    for item, payload in zip(receipt['payloads'], expected):
        require({name: item[name] for name in payload} == payload and type(item['missing']) is bool, 'cache payload declaration differs')
        if payload['missing']:
            require(all(item[name] is None for name in nullable), 'missing payload has cache operations')
            continue
        info = item['stat']
        require(set(info) == {'dev','ino','size','nlink','uid','mtime_ns','ctime_ns'}, 'cache stat fields differ')
        for name, value in info.items():
            runner.integer(value, 'cache stat ' + name)
        require(info['size'] == payload['length'] and info['nlink'] == 1, 'cache file size/link count differs')
        pages = (payload['length'] + page_size - 1) // page_size
        require(type(item['advice_length']) is int and item['advice_length'] == pages * page_size, 'cache advice range differs')
        for phase in ('before', 'after'):
            snapshot = item[phase]
            require(type(snapshot['total_pages']) is int and snapshot['total_pages'] == pages, 'cache page coverage differs')
            resident = runner.integer(snapshot['resident_pages'], 'resident pages')
            require(resident <= pages and (phase != 'after' or resident == 0), 'cold payload still resident')
            observed = runner.integer(snapshot['observed_monotonic_ns'], 'cache observation', started)
            require(observed <= completed, 'cache observation after completion')
        flushed = runner.integer(item['fsync_completed_monotonic_ns'], 'cache fsync', item['before']['observed_monotonic_ns'])
        advised = runner.integer(item['advice_completed_monotonic_ns'], 'cache advice', flushed)
        require(advised <= item['after']['observed_monotonic_ns'], 'cache observation preceded eviction')
        observations.append(item['after']['observed_monotonic_ns']); advices.append(advised)
        path = evidence.directory / sample / 'fixture' / payload['relative_path']
        if not metadata.get('discard_verified_payload', False):
            require(path.is_file() and runner.payload_stat(path.stat()) == info, 'retained cache payload identity changed')
    require(not observations or min(observations) >= max(advices), 'cache final observations preceded another eviction')
    return dict(cache_mode='cold', cache_preparation_sha256=sha, cache_run_requested_monotonic_ns=requested)


def read_sample(evidence, metadata, plan, ordinal, variant):
    sample = f'{plan["pair_index"]:04d}-{ordinal}-{variant}'
    directory = evidence.directory / sample
    root = directory / 'fixture'
    timing = metadata['variants'][variant]
    binary = metadata['provenance'][variant]['binary']
    prepared = None
    for stage in ('prepare', 'run', 'verify'):
        prefix = sample + '/' + stage + '/'
        command = [binary, stage, '--root', str(root)]
        if stage == 'prepare':
            for name in ('kind', 'layout', 'condition', 'mib', 'piece_kib'):
                command.extend(['--' + name.replace('_', '-'), str(plan['case'][name])])
        elif stage == 'run':
            command.extend(['--timing', timing])
        require(evidence.json(prefix + 'command.json') == command, 'raw command differs from schedule')
        resource = evidence.json(prefix + 'resources.json')
        require(type(resource['exit_code']) is int and resource['exit_code'] == 0 and resource['timed_out'] is False and resource['interrupted'] is False, 'raw stage failed')
        for field in ('process_seconds', 'cpu_user_seconds', 'cpu_system_seconds'):
            runner.finite(resource[field], field)
        runner.integer(resource['peak_rss_bytes'], 'peak_rss_bytes')
        value = runner.load_result(evidence.path(prefix + 'stdout.jsonl'), stage, plan['case'], root, prepared)
        event = runner.recovery_event(evidence.text(prefix + 'stderr.log'), value, stage == 'run' and timing == 'on', metadata.get('pipeline_min_kib', 1), metadata.get('blocking_read_max_kib', 2048))
        if stage == 'prepare':
            prepared = value
        if stage == 'run':
            row = dict(plan, variant=variant, timing=timing, directory=str(directory), status='success',
                       **resource, elapsed_ns=value['elapsed_ns'], cpu_seconds=resource['cpu_user_seconds'] + resource['cpu_system_seconds'],
                       fixture=value, recovery_event=event, independent_verification_passed=True)
    cached = evidence.json(sample + '/result.json')
    row.update(check_cache(evidence, sample, metadata, prepared, cached))
    require(row == cached, 'cached result differs from reparsed raw evidence')
    check_retention(evidence, sample, row['fixture'], metadata.get('discard_verified_payload', False), metadata.get('cache_mode', 'warm'))
    return row


def analyze(directory):
    directory = Path(directory).resolve(strict=True)
    evidence = Evidence(directory)
    require(not (directory / 'failure.json').exists(), 'matrix contains failure.json')
    metadata = evidence.json('metadata.json')
    require(metadata['schema_version'] == 1 and metadata['comparison'] in ('baseline', 'timing'), 'unsupported metadata')
    expected_modes = dict(before='off', after='on' if metadata['comparison'] == 'timing' else 'off')
    require(metadata['variants'] == expected_modes, 'unexpected timing modes')
    check_provenance(metadata, evidence)
    plans = metadata['schedule']
    require(bool(plans), 'empty matrix')
    first = plans[0]['iteration']
    require(type(first) is int and first <= 0, 'invalid initial iteration')
    cases = [plan['case'] for plan in plans if plan['iteration'] == first]
    require(len({json.dumps(case,sort_keys=True) for case in cases}) == len(cases), 'duplicate cases')
    count = max(plan['iteration'] for plan in plans) + 1
    expected = [dict(plan, pair_index=index) for index, plan in enumerate(runner.schedule(cases, -first, count))]
    require(plans == expected, 'schedule omissions/duplicates/order mismatch')
    require(metadata['formal_order_balanced_per_case'] == (count % 2 == 0), 'incorrect order balance declaration')
    rows = []; pairs = []
    for plan in plans:
        pair = [read_sample(evidence, metadata, plan, ordinal, variant) for ordinal, variant in enumerate(plan['order'])]
        for field in ('identity', 'source_sha256', 'bytes', 'payload_bytes', 'pieces', 'expected_valid', 'v1_file_view'):
            require(pair[0]['fixture'][field] == pair[1]['fixture'][field], 'paired fixture geometry differs')
        rows.extend(pair); pairs.append(runner.pair_results(plan, pair))
    for name, values in (('results.jsonl', rows), ('pairs.jsonl', pairs)):
        require([runner.strict_json(line) for line in evidence.text(name).splitlines()] == values, 'append-only records differ: ' + name)
    actual_samples = {p.name for p in directory.iterdir() if p.is_dir() and re.fullmatch(r'\d+-[01]-(before|after)', p.name)}
    require(actual_samples == {Path(row['directory']).name for row in rows}, 'unlisted or missing sample directory')
    summary = evidence.json('summary.json')
    require(summary['data_valid'] is True and summary['completed'] is True and summary['observed_samples'] == len(rows) and summary['planned_samples'] == len(rows) and summary['failed_samples'] == 0, 'matrix was not completed successfully')
    groups = []
    for case in cases:
        formal = [row for row in rows if row['case'] == case and not row['warmup']]
        matched = [pair for pair in pairs if pair['case'] == case and not pair['warmup']]
        on = [row for row in formal if row['timing'] == 'on']
        require(len({(row['recovery_event']['schema'], row['recovery_event'].get('pipeline'), row['recovery_event'].get('read_mode')) for row in on}) <= 1, 'cannot pool mixed diagnostic schemas/algorithms')
        median = statistics.median([row['elapsed_ns'] for row in on]) if on else None
        details = [dict(directory=row['directory'],pair_index=row['pair_index'],variant=row['variant'],elapsed_ns=row['elapsed_ns'],
                        cpu_seconds=row['cpu_seconds'],peak_rss_bytes=row['peak_rss_bytes'],
                        slow=slow_sample(row['elapsed_ns'],median),same_sample=decomposition(row)) for row in on]
        group = dict(case=case, formal_pairs=len(matched), on_median_ns=median,
                     slow_count=sum(row['slow'] for row in details), on_samples=details,
                     slowest_on=sorted(details,key=lambda row:(-row['elapsed_ns'],row['pair_index']))[:3],
                     worst_pair=max(matched,key=lambda pair:pair['ratios']['elapsed_ns_after_over_before']),
                     paired_ratios={name:runner.distribution([pair['ratios'][name] for pair in matched])
                                    if all(pair['ratios'][name] is not None for pair in matched) else None for name in matched[0]['ratios']})
        groups.append(group)
    return dict(schema_version=1,data_valid=True,matrix=str(directory),comparison=metadata['comparison'],cache_mode=metadata.get('cache_mode', 'warm'),cache_condition=metadata['cache_condition'],
                formal_samples=sum(not row['warmup'] for row in rows),warmup_samples=sum(row['warmup'] for row in rows),
                slow_rule=dict(ratio_at_least=1.5,extra_ns_at_least=10_000_000,reference='same condition formal on outer recovery median'),
                provenance=metadata['provenance'],recorded_runner_sha256=metadata['runner_sha256'],
                analyzer_sha256=runner.digest(__file__),parser_sha256=runner.digest(runner.__file__),
                evidence_sha256=evidence.hashes,groups=groups,rows=rows,pairs=pairs,
                limits=[('Cold client OS payload page cache: every existing payload had zero mincore residency after fsync/fadvise, before run request. Observations are snapshots, not a guarantee against later refaults; NFS server, device and metadata caches are not controlled.' if metadata.get('cache_mode') == 'cold' else 'Warm after fresh prepare; no verified residency guarantee or cold-cache inference.'),
                        'Internal matrix schedule is checked. Completeness against an external preregistered plan must be audited separately.',
                        'Retention binds all currently retained fixture metadata. If both a file and its original SHA entry disappeared, raw independent verify logs remain the evidence of prior verification.',
                        'Main phases partition event elapsed. Read work and hash lifecycle overlap each other; never add them to wall time.',
                        'Blocking-piece read work measures worker-internal wall intervals; async_piece and historical schema 2/3 read work include async await scheduling. These are different scopes.',
                        'Blocking-piece preparation occurs before submission. Its queue/run/observe conserve lifecycle, and preparation plus lifecycle fits inside pipeline; hash may overlap both. Async/serial modes report zero blocking-read fields.',
                        'Queue includes spawn overhead. Observe includes worker cleanup/payload drop and waiting for async poll; neither is a pure scheduler metric.',
                        'Only the same on sample supplies its diagnostic breakdown; off samples have null diagnostics and cannot borrow another run.',
                        'Per-job maxima may come from different jobs; aggregate fields do not identify piece indices or OS causes.',
                        'Source/binary SHA matching and raw logs bind evidence; external build logs remain necessary to prove compilation provenance.'])


def markdown(report):
    lines = ['# Recovery same-run tail analysis', '', f"Cache: `{report['cache_mode']}` (`{report['cache_condition']}`). Matrix: `{report['matrix']}`. Formal {report['formal_samples']}; warmup {report['warmup_samples']}. Raw evidence accepted.",
             '', 'Slow label: same-condition formal on recovery time ≥ 1.5× median **and** ≥ median + 10 ms. All samples remain in JSON; top three are reported even with no slow label.']
    for group in report['groups']:
        lines.extend(['', '## ' + json.dumps(group['case'],sort_keys=True), '',
                      f"Pairs: {group['formal_pairs']}; slow on samples: {group['slow_count']}; on median ns: {group['on_median_ns']}.",
                      'Paired after/before median/min/max: `' + json.dumps(group['paired_ratios'],sort_keys=True) + '`.',
                      'Worst pair: `' + json.dumps(group['worst_pair'],sort_keys=True) + '`.'])
        for row in group['slowest_on']:
            lines.extend(['', f"### Pair {row['pair_index']}: {row['elapsed_ns']} ns; slow={row['slow']}",
                          f"Raw sample: `{row['directory']}`.", '', 'Exclusive main ns: `' + json.dumps(row['same_sample']['exclusive_main_ns'],sort_keys=True) + '`.',
                          'Read mode/scope: `' + json.dumps({key: row['same_sample'][key] for key in ('read_mode', 'read_work_scope')},sort_keys=True) + '`.',
                          'Overlapping read work ns: `' + json.dumps(row['same_sample']['overlapping_read_work_ns'],sort_keys=True) + '`.',
                          'Overlapping read lifecycle: `' + json.dumps(row['same_sample']['overlapping_read_lifecycle'],sort_keys=True) + '`.',
                          'Overlapping hash lifecycle: `' + json.dumps(row['same_sample']['overlapping_hash_lifecycle'],sort_keys=True) + '`.'])
    lines.extend(['', '## Interpretation limits', '', *['- ' + limit for limit in report['limits']], ''])
    return '\n'.join(lines)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True,help='new output directory for report.json and report.md')
    args=parser.parse_args(argv)
    require(not args.output.exists(), 'output already exists')
    report=analyze(args.input)
    args.output.mkdir(parents=True,exist_ok=False)
    runner.write_json(args.output/'report.json',report)
    (args.output/'report.md').write_text(markdown(report))
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (ValueError,KeyError,TypeError,OSError) as error:
        print('recovery tail validation failed: ' + str(error),file=sys.stderr)
        sys.exit(1)

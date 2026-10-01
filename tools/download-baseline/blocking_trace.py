"""Validate opt-in Tokio checkpoint traces without running or changing I/O.

Durations are observed span/await boundaries, not pure syscall or disk timings.
"""
import hashlib
import json
from pathlib import Path
import re
import statistics
from collections import Counter, defaultdict

DERIVED_FIELDS = ('pre_spawn_ns', 'spawn_to_poll_ns', 'closure_poll_ns', 'closure_end_to_await_ns')
FUNCTIONS = {
    'sync_data': 'tokio::fs::file::File::sync_data',
    'rename': 'tokio::fs::rename::rename',
}
CLOSURES = re.compile(r'^(?:::\{\{closure\}\})+$')
U64_MAX = 2**64 - 1


def require(condition, message):
    if not condition:
        raise ValueError(message)


def uint(value, name):
    require(type(value) is int and 0 <= value <= U64_MAX, f'{name}: expected u64, not bool/null')
    return value


def true(value, name):
    require(value is True, f'{name}: must be true')


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f'duplicate JSON key: {key}')
        result[key] = value
    return result


def invalid_constant(value):
    raise ValueError(f'nonfinite JSON value: {value}')


def function_matches(value, operation):
    if not isinstance(value, str):
        return False
    # Tokio may box a large closure. Allow that exact wrapper, not arbitrary
    # prefix/suffix matches that could mistake unrelated work for filesystem I/O.
    while value.startswith('alloc::boxed::Box<') and value.endswith('>'):
        value = value[len('alloc::boxed::Box<'):-1]
    base = FUNCTIONS[operation]
    if not value.startswith(base):
        return False
    suffix = value[len(base):]
    if operation == 'rename' and suffix.startswith('<'):
        # type_name preserves rename's generic path argument types. Consume one
        # balanced list, never accept a similarly named function or extra tail.
        depth = 0
        end = None
        for index, character in enumerate(suffix):
            if character == '<':
                depth += 1
            elif character == '>':
                depth -= 1
                if depth == 0:
                    end = index
                    break
        if end is None or end <= 1:
            return False
        suffix = suffix[end + 1:]
    return CLOSURES.fullmatch(suffix) is not None


def distribution(values):
    require(bool(values), 'empty timing population')
    ordered = sorted(values)
    n = len(values)
    return {'count': n, 'sum_ns': sum(values), 'mean_ns': statistics.mean(values),
            'p50_ns': statistics.median(ordered),
            'p95_ns': ordered[95 * (n - 1) // 100],
            'p99_ns': ordered[99 * (n - 1) // 100],
            'min_ns': ordered[0], 'max_ns': ordered[-1]}


def summarize(records, include_windows=False):
    records = sorted(records, key=lambda r: (r['start_ns'], r['phase_id']))
    fields = ('phase_elapsed_ns', *DERIVED_FIELDS)
    result = {'events': len(records),
              'distributions': {field: distribution([r[field] for r in records]) for field in fields}}
    if include_windows:
        result['ordered_windows'] = {}
        for size in (16, 32):
            blocks = []
            for start in range(0, len(records), size):
                block = records[start:start + size]
                blocks.append({'first_event_ordinal': start + 1,
                               'last_event_ordinal': start + len(block), 'events': len(block),
                               'first_phase_id': block[0]['phase_id'], 'last_phase_id': block[-1]['phase_id'],
                               'start_ns': block[0]['start_ns'],
                               'last_await_completed_ns': block[-1]['await_completed_ns'],
                               'durations': {field: {
                                   'sum_ns': sum(r[field] for r in block),
                                   'mean_ns': statistics.mean(r[field] for r in block),
                                   'max_ns': max(r[field] for r in block)} for field in fields}})
            result['ordered_windows'][str(size)] = blocks
    return result


def validate_trace(trace, fixture):
    require(isinstance(trace, dict), 'trace must be an object')
    require(type(trace.get('schema_version')) is int and trace['schema_version'] == 1,
            'unsupported trace schema')
    for field, expected in [('capture', 'tokio-blocking-checkpoint'),
                            ('clock', 'Instant relative nanoseconds'),
                            ('feature', 'checkpoint-blocking-diagnostics')]:
        require(trace.get(field) == expected, f'invalid {field}')
    true(trace.get('complete'), 'trace complete')
    true(trace.get('run_success'), 'trace run_success')
    require(uint(trace.get('capacity'), 'capacity') > 0, 'capacity must be positive')
    require(uint(trace.get('overflow_events'), 'overflow_events') == 0, 'trace overflow')
    require(trace.get('issues') == [], 'trace issues must be an empty list')
    phases = trace.get('phases')
    require(isinstance(phases, list) and bool(phases), 'empty trace: missing feature/cfg/capture')
    kind = fixture.get('kind')
    require(kind in ('v1', 'hybrid', 'v2'), 'unsupported fixture kind')
    backend = 'v2' if kind == 'v2' else 'v1'
    roles = ('resume',) if kind == 'v2' else ('manifest', 'sidecar')
    piece_bytes = uint(fixture.get('piece_kib'), 'fixture piece_kib') * 1024
    require(piece_bytes > 0, 'piece size must be positive')
    tasks = fixture.get('task_results')
    require(isinstance(tasks, list) and bool(tasks), 'fixture has no task results')
    require(uint(fixture.get('tasks'), 'fixture tasks') == len(tasks), 'fixture task count mismatch')
    expected = {}
    for task in tasks:
        task_id = task.get('task_id')
        require(isinstance(task_id, str) and bool(task_id) and task_id not in expected,
                'invalid/duplicate fixture task_id')
        true(task.get('verified'), 'fixture verified')
        true(task.get('checkpoint_complete'), 'fixture checkpoint_complete')
        verified_bytes = uint(task.get('verified_bytes'), 'fixture verified_bytes')
        require(verified_bytes > 0, 'empty task cannot establish expected checkpoint writes')
        expected[task_id] = (verified_bytes + piece_bytes - 1) // piece_bytes
    phase_ids, span_ids, tokio_ids = set(), set(), set()
    counts, writes, records = Counter(), {}, []
    for phase in phases:
        require(isinstance(phase, dict), 'phase must be an object')
        phase_id = uint(phase.get('phase_id'), 'phase_id')
        require(phase_id not in phase_ids, 'duplicate phase_id')
        phase_ids.add(phase_id)
        write_id = uint(phase.get('write_id'), 'write_id')
        task_id, role, operation = phase.get('task_id'), phase.get('role'), phase.get('phase')
        require(isinstance(task_id, str) and task_id in expected, 'unknown task identity')
        require(phase.get('backend') == backend and role in roles, 'backend/role identity mismatch')
        require(operation in FUNCTIONS, 'unknown phase operation')
        for field in ('completed', 'success', 'closed'):
            true(phase.get(field), 'phase ' + field)
        start = uint(phase.get('start_ns'), 'start_ns')
        end = uint(phase.get('await_completed_ns'), 'await_completed_ns')
        children = phase.get('blocking_children')
        require(isinstance(children, list) and len(children) == 1, 'phase must have exactly one blocking child')
        child = children[0]
        require(isinstance(child, dict), 'blocking child must be an object')
        span_id = uint(child.get('span_id'), 'span_id')
        task = uint(child.get('tokio_task_id'), 'tokio_task_id')
        require(span_id not in span_ids and task not in tokio_ids, 'duplicate blocking identity')
        span_ids.add(span_id)
        tokio_ids.add(task)
        true(child.get('closed'), 'child closed')
        require(child.get('classification') == 'completed_closure', 'unverified/cancelled child')
        require(uint(child.get('enter_count'), 'enter_count') == 2
                and uint(child.get('exit_count'), 'exit_count') == 2,
                'expected execution pair plus Instrumented drop pair')
        require(function_matches(child.get('function'), operation), 'wrong filesystem closure function')
        names = ('created_ns', 'first_enter_ns', 'first_exit_ns', 'last_enter_ns', 'last_exit_ns')
        times = [start, *[uint(child.get(name), name) for name in names], end]
        require(all(a <= b for a, b in zip(times, times[1:])), 'nonmonotonic lifecycle timestamps')
        computed = dict(zip(DERIVED_FIELDS, (times[1] - start, times[2] - times[1],
                                            times[3] - times[2], end - times[3])))
        derived = child.get('derived')
        require(isinstance(derived, dict) and set(derived) == set(DERIVED_FIELDS), 'missing/invalid derived fields')
        for field, value in computed.items():
            require(uint(derived[field], field) == value, f'incorrect derived {field}')
        identity = (task_id, role)
        if write_id not in writes:
            writes[write_id] = {'identity': identity, 'phases': {}}
        write = writes[write_id]
        require(write['identity'] == identity and operation not in write['phases'],
                'write identity mismatch or duplicate operation')
        write['phases'][operation] = (start, end)
        counts[task_id, role, operation] += 1
        records.append({'phase_id': phase_id, 'write_id': write_id, 'task_id': task_id,
                        'backend': backend, 'role': role, 'phase': operation,
                        'start_ns': start, 'await_completed_ns': end,
                        'phase_elapsed_ns': end - start, **computed})
    wanted = {(task_id, role, operation): pieces for task_id, pieces in expected.items()
              for role in roles for operation in FUNCTIONS}
    require(dict(counts) == wanted, 'checkpoint phase count does not match verified pieces/roles')
    for write in writes.values():
        require(set(write['phases']) == set(FUNCTIONS), 'write missing sync or rename')
        require(write['phases']['sync_data'][1] <= write['phases']['rename'][0],
                'rename begins before its sync completed')
    require(len(phases) + len(span_ids) <= trace['capacity'], 'trace exceeds declared record capacity')
    grouped, by_phase = defaultdict(list), defaultdict(list)
    for record in records:
        grouped[record['task_id'], record['role'], record['phase']].append(record)
        by_phase[record['phase']].append(record)
    return {
        'analysis_schema': 1, 'trace_schema': 1, 'kind': kind, 'backend': backend,
        'validated_phase_count': len(phases), 'validated_blocking_children': len(span_ids),
        'validated_write_count': len(writes), 'expected_pieces_by_task': expected,
        'by_phase': {operation: summarize(selected) for operation, selected in sorted(by_phase.items())},
        'by_task_role_phase': [{'task_id': task, 'role': role, 'phase': operation,
                               **summarize(selected, include_windows=True)}
                              for (task, role, operation), selected in sorted(grouped.items())],
        'methods': {
            'validation': 'all successful/closed phases, one matching completed blocking child, two enter/exit pairs, full fixture piece/role counts; derive durations again from monotonic timestamps',
            'units': 'raw timestamps/durations/sums are integer nanoseconds; arithmetic mean/median may be fractional; unit does not imply nanosecond clock accuracy',
            'quantiles': 'actual individual phase events; P50 median, P95/P99 lower order statistic sorted[floor(p*(N-1))]',
            'windows': 'all events sorted by phase start within task/role/operation; consecutive 16/32-event blocks with actual partial-block denominator, not fixed wall-time windows',
            'pre_spawn': 'phase span creation to blocking span creation; includes preparation/submission before child creation',
            'spawn_to_poll': 'blocking span creation to first enter; includes submission, queue and thread scheduling, not pure queue time',
            'closure_poll': 'first enter to first exit; blocking poll/closure interval, not pure syscall/device time; the second Instrumented drop pair is excluded',
            'closure_end_to_await': 'first exit to explicit await completion; includes drop, notification and asynchronous resumption',
            'overlap': 'four segments partition one observed phase duration; phase total is their parent, never add it again. Concurrent task sums are not wall-time shares',
        },
    }


def load_trace(path, fixture):
    """Return a validated summary for an already run.py-validated fixture."""
    path = Path(path).resolve(strict=True)
    raw = path.read_bytes()
    trace = json.loads(raw, object_pairs_hook=unique_object, parse_constant=invalid_constant)
    try:
        result = validate_trace(trace, fixture)
    except (KeyError, TypeError) as error:
        raise ValueError(f'invalid trace structure: {error}') from error
    result.update(trace_path=str(path), raw_sha256=hashlib.sha256(raw).hexdigest(),
                  validator_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    return result

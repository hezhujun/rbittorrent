import hashlib
import json
from pathlib import Path
import statistics

AUDIT = Path('/tmp/rb-v1-batch-independent-audit.json')
OUTPUT = Path('/tmp/rb-v1-batch-descriptive-summary.json')
TABLE = Path('/tmp/rb-v1-batch-descriptive-table.md')
CASE = ('kind', 'storage_layout', 'tasks', 'piece_kib', 'mib_per_task', 'checkpoint_timing')
METRICS = ('verified_mib_per_second', 'download_seconds', 'cpu_user_seconds',
           'cpu_system_seconds', 'cpu_total_seconds', 'cpu_average_cores', 'peak_rss_mib')

def summary(values):
    return {'min': min(values), 'median': statistics.median(values), 'max': max(values), 'values_in_iteration_order': values}


def main():
    audit = json.loads(AUDIT.read_text())
    assert audit['status'] == 'passed'
    result = {'audit_sha256': hashlib.sha256(AUDIT.read_bytes()).hexdigest(),
              'script_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              'methods': 'Formal runs only; each group/case reported separately with all paired ratios. CPU/RSS cover the entire fixture including seed, setup, validation and cleanup. CPU resource observations cannot be reconstructed from stdout; this summary uses previously audited stored rows. Data-quality PASS is independent of performance direction. Min/median/max of per-process metrics are not event tail latency. No historical global-lock comparison.', 'groups': []}
    table = []
    for group in audit['groups']:
        name = group['name']
        root = Path('/tmp/rb-v1-batch-' + name + '-20261001')
        raw = (root / 'results.jsonl').read_bytes()
        assert hashlib.sha256(raw).hexdigest() == group['input_sha256']['results.jsonl']
        rows = [json.loads(line) for line in raw.decode().splitlines()]
        cases = []
        table += ['', '### ' + name, '', '| case | throughput old/new median [min,max] MiB/s | median ratio change | all paired changes % | CPU average cores old/new median | CPU total sec old/new median | RSS old/new median MiB |', '|---|---|---|---|---|---|---|']
        for verified_case in group['cases']:
            case = verified_case['case']
            selected = [row for row in rows if not row['warmup'] and all(row[key] == case[key] for key in CASE)]
            variants = {}
            for variant in ('before', 'after'):
                samples = sorted((row for row in selected if row['variant'] == variant), key=lambda row: row['iteration'])
                for row in samples:
                    row['cpu_total_seconds'] = row['cpu_user_seconds'] + row['cpu_system_seconds']
                    row['peak_rss_mib'] = row['peak_rss_bytes'] / 1048576
                variants[variant] = {'artifacts': [row['artifact_directory'] for row in samples],
                                     'metrics': {metric: summary([row[metric] for row in samples]) for metric in METRICS}}
            cases.append({**verified_case, 'variants': variants})
            def metrics(metric, ranges=False):
                values = []
                for variant in ('before', 'after'):
                    stats = variants[variant]['metrics'][metric]
                    values.append(f'{stats["median"]:.3f}' + (f' [{stats["min"]:.3f},{stats["max"]:.3f}]' if ranges else ''))
                return ' → '.join(values)
            table.append('| ' + '/'.join(str(case[key]) for key in ('kind','storage_layout','tasks')) + ' | '
                         + metrics('verified_mib_per_second', True) + ' | '
                         + f'{verified_case["median_ratio_change_percent"]:+.3f}%' + ' | '
                         + ', '.join(f'{value:+.3f}' for value in verified_case['paired_changes_percent']) + ' | '
                         + ' | '.join(metrics(metric) for metric in ('cpu_average_cores','cpu_total_seconds','peak_rss_mib')) + ' |')
        result['groups'].append({'name': name, 'results_sha256': hashlib.sha256(raw).hexdigest(), 'cases': cases})
    with OUTPUT.open('x') as stream:
        json.dump(result, stream, indent=2, allow_nan=False)
        stream.write('\n')
    TABLE.write_text('\n'.join(table) + '\n')
    print('\n'.join(table))

if __name__ == '__main__':
    main()

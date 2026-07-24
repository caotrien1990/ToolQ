import argparse
import csv
import json
import os
import urllib.request

QUERIES = [
    'council worker routing',
    'review_apply candidate',
    'dedup merge distilled',
    'query aware rerank cache',
    'metadata enrich subject tags',
    'rawcut whitespace',
    'mcp config',
    'idle watcher gpu',
    'qsleep cluster lease',
    'No response requested',
    'guardrail candidate triage',
    'machine_cluster_report timeout',
]

DEFAULT_GROUP_MAP = {
    'council worker routing': 'A',
    'review_apply candidate': 'A',
    'dedup merge distilled': 'A',
    'query aware rerank cache': 'A',
    'metadata enrich subject tags': 'A',
    'rawcut whitespace': 'B',
    'mcp config': 'B',
    'idle watcher gpu': 'B',
    'qsleep cluster lease': 'B',
    'No response requested': 'C',
    'guardrail candidate triage': 'C',
    'machine_cluster_report timeout': 'C',
}

CSV_FIELDS = [
    'query_case', 'group', 'hit_rank', 'chunk_id', 'correct_chunk_id',
    'mapping_status', 'is_correct',
    'post_blend_score', 'rerank_rank', 'cache_hit', 'pre_blend_score',
    'score_A', 'score_B', 'score_C', 'source', 'subject',
]

URL = 'http://127.0.0.1:8082/query'


def parse_args():
    parser = argparse.ArgumentParser(description='Run Step 3 query benchmark with V-d score instrumentation.')
    parser.add_argument('--mapping', default='bench_step3_correct_chunks.json', help='JSON mapping for verified correct chunk IDs.')
    parser.add_argument('--output', default='bench_vd_results.csv', help='CSV output path.')
    parser.add_argument('--url', default=URL, help='Query endpoint URL.')
    parser.add_argument('--top-k', type=int, default=5, help='Number of hits requested per query.')
    parser.add_argument('--dry-run', '--no-live', action='store_true', help='Validate setup without calling the live query endpoint.')
    return parser.parse_args()


def load_mapping(path):
    if not os.path.exists(path):
        return {}, DEFAULT_GROUP_MAP.copy(), {q: 'UNKNOWN' for q in QUERIES}, 0, len(QUERIES)
    with open(path, 'r', encoding='utf-8') as f:
        raw = json.load(f)
    entries = raw.get('queries', raw)
    correct_chunks = {}
    group_map = DEFAULT_GROUP_MAP.copy()
    mapping_status = {}
    approved = 0
    unknown = 0
    for query in QUERIES:
        entry = entries.get(query, {}) if isinstance(entries, dict) else {}
        status = 'UNKNOWN'
        if isinstance(entry, dict):
            group_map[query] = entry.get('group') or group_map.get(query, '')
            chunk_id = entry.get('correct_chunk_id')
            raw_status = entry.get('status', entry.get('verification_status'))
            if raw_status:
                status = str(raw_status).upper()
        else:
            chunk_id = entry
            if chunk_id not in (None, '') and str(chunk_id).upper() != 'UNKNOWN':
                status = 'APPROVED'
        if chunk_id is None or chunk_id == '' or str(chunk_id).upper() == 'UNKNOWN':
            correct_chunks[query] = None
            mapping_status[query] = 'UNKNOWN'
            unknown += 1
            continue
        try:
            correct_chunks[query] = int(chunk_id)
            status = 'APPROVED' if status == 'UNKNOWN' else status
            mapping_status[query] = status
            if status == 'APPROVED':
                approved += 1
        except (TypeError, ValueError):
            correct_chunks[query] = None
            mapping_status[query] = 'UNKNOWN'
            unknown += 1
    return correct_chunks, group_map, mapping_status, approved, unknown


def to_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def to_int_or_none(value):
    if value is None or value == '':
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def recover_pre_blend(post_score, rerank_rank):
    post = to_float(post_score)
    rank = to_int_or_none(rerank_rank)
    if rank is None or rank < 1:
        return round(post, 4)
    return max(0.0, round((post - 0.4 * (1.0 / max(rank, 1))) / 0.6, 4))


def score_A(pre, rank):
    rank = to_int_or_none(rank)
    if rank is None or rank < 1:
        return round(pre, 4)
    return round(0.6 * pre + 0.4 * (1.0 / max(rank, 1)), 4)


def score_B(pre, rank):
    rank = to_int_or_none(rank)
    if rank is None or rank < 1:
        return round(pre, 4)
    return round(0.4 * pre + 0.6 * (1.0 / max(rank, 1)), 4)


def score_C(pre, rank):
    rank = to_int_or_none(rank)
    if rank is None or rank < 1:
        return round(pre, 4)
    return round(0.5 * pre + 0.5 * (1.0 / max(rank, 1)), 4)


def extract_hits(data):
    hits_list = data.get('results', data.get('hits', data.get('data', [])))
    if isinstance(hits_list, dict):
        hits_list = hits_list.get('results', hits_list.get('hits', []))
    return hits_list if isinstance(hits_list, list) else []


def correct_verdict(chunk_id, correct_chunk_id):
    if correct_chunk_id is None:
        return 'UNKNOWN'
    try:
        return 1 if int(chunk_id) == int(correct_chunk_id) else 0
    except (TypeError, ValueError):
        return 0


def build_csv_rows(query, hits_list, correct_chunks, group_map, mapping_status):
    rows = []
    correct_chunk_id = correct_chunks.get(query)
    status = mapping_status.get(query, 'UNKNOWN')
    for hit_rank, hit in enumerate(hits_list[:5], 1):
        chunk_id = hit.get('id', hit.get('chunk_id', hit.get('memory_id', '')))
        post_score = hit.get('score', hit.get('distance', hit.get('similarity', 0)))
        rerank_rank = to_int_or_none(hit.get('rerank_rank'))
        cache_hit = 1 if rerank_rank is not None else 0
        pre_blend = recover_pre_blend(post_score, rerank_rank)
        rows.append({
            'query_case': query,
            'group': group_map.get(query, ''),
            'hit_rank': hit_rank,
            'chunk_id': chunk_id,
            'correct_chunk_id': correct_chunk_id if correct_chunk_id is not None else '',
            'mapping_status': status,
            'is_correct': correct_verdict(chunk_id, correct_chunk_id),
            'post_blend_score': to_float(post_score),
            'rerank_rank': rerank_rank if rerank_rank is not None else '',
            'cache_hit': cache_hit,
            'pre_blend_score': pre_blend,
            'score_A': score_A(pre_blend, rerank_rank),
            'score_B': score_B(pre_blend, rerank_rank),
            'score_C': score_C(pre_blend, rerank_rank),
            'source': hit.get('source', ''),
            'subject': hit.get('subject', hit.get('metadata', {}).get('subject', '?')),
        })
    return rows


def write_csv(path, rows):
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def main():
    args = parse_args()
    correct_chunks, group_map, mapping_status, approved_count, unknown_count = load_mapping(args.mapping)
    results = []
    csv_rows = []

    print('=== STEP 3: TEST QUERIES ===')
    if args.dry_run:
        print(f'DRY_RUN: queries={len(QUERIES)}, approved_mappings={approved_count}, unknown_mappings={unknown_count}, mapping={args.mapping}')
        print('DRY_RUN: no live query and no CSV write')
        return

    for i, q in enumerate(QUERIES, 1):
        body = json.dumps({'q': q, 'top_k': args.top_k}).encode('utf-8')
        req = urllib.request.Request(args.url, data=body, headers={'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode('utf-8'))

            hits_list = extract_hits(data)
            n_hits = len(hits_list)
            top_score = hits_list[0].get('score', hits_list[0].get('distance', hits_list[0].get('similarity', '?'))) if n_hits > 0 else 0
            top_subject = hits_list[0].get('subject', hits_list[0].get('metadata', {}).get('subject', '?')) if n_hits > 0 else '?'
            csv_rows.extend(build_csv_rows(q, hits_list, correct_chunks, group_map, mapping_status))

            # Classify
            if n_hits >= 3 and float(top_score) > 0.6 if top_score != '?' else False:
                grade = 'HIT'
            elif n_hits >= 1:
                grade = 'WEAK_HIT'
            else:
                grade = 'NO'

            print(f'Q{i}: "{q}"')
            print(f'  hits={n_hits}, top_score={top_score}, subject={top_subject}, grade={grade}')
            results.append({'q': q, 'n_hits': n_hits, 'top_score': top_score, 'subject': top_subject, 'grade': grade})
        except Exception as e:
            print(f'Q{i}: "{q}" -> ERROR: {e}')
            results.append({'q': q, 'n_hits': 0, 'top_score': 0, 'subject': '?', 'grade': 'ERROR'})

    print()
    hit_count = sum(1 for r in results if r['grade'] == 'HIT')
    weak_count = sum(1 for r in results if r['grade'] == 'WEAK_HIT')
    no_count = sum(1 for r in results if r['grade'] in ('NO', 'ERROR'))
    print(f'SUMMARY: HIT={hit_count}, WEAK_HIT={weak_count}, NO/ERROR={no_count}')
    print(f'MAPPING_SUMMARY: APPROVED={approved_count}, UNKNOWN={unknown_count}')
    print(f'QUERY_ACCURACY: {hit_count}/{len(QUERIES)} = {hit_count/len(QUERIES)*100:.0f}%')
    write_csv(args.output, csv_rows)
    print(f'CSV written: {args.output} ({len(csv_rows)} rows, unknown_mappings={unknown_count})')


if __name__ == '__main__':
    main()

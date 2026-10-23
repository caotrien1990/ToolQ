import json, glob, os
jdir = 'D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/logs/writer_transactions'
# Find vector journals with both admitted and released
import time
results = []
for f in glob.glob(jdir + '/*.jsonl')[:50]:
    try:
        adm = None; rel = None
        for line in open(f, encoding='utf-8'):
            e = json.loads(line)
            if e.get('writer') == 'vector':
                if e.get('event') == 'admitted': adm = e.get('ts')
                if e.get('event') == 'released': rel = e
        if adm and rel:
            hold = rel.get('hold_ms', 0) / 1000
            results.append((os.path.basename(f), hold))
    except: pass
results.sort(key=lambda x: -x[1])
print('vector runs found:', len(results))
for name, hold in results[:10]:
    print('%s: %.1fs' % (name, hold))

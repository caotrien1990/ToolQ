import hashlib
files = [
    'bin/clm_librarian_vector.py',
    'bin/clm_semantic_embed.py',
    'bin/clm_lib/routes_read.py',
    'bin/clm_lib/ingest_content_policy.py',
    'bin/clm_librarian_distill.py',
    'bin/clm_folder_watcher.py',
    'bin/clm_lib/input_pipeline.py',
]
expected = {
    'bin/clm_librarian_vector.py': '1553163adbb0c26ad95fd9379f392e29d250cc789498204a6bb60b911cce5b08',
    'bin/clm_semantic_embed.py': 'f877cf6992ca9d654cbe44fd53f8aeef395f2c7f6c75d698c2c8e719a1eef7e3',
    'bin/clm_lib/routes_read.py': '1c2eae2048cb8e8223f82f94ecf75567dc74ed9ddcaf28ed4abe512d762ae26b',
    'bin/clm_lib/ingest_content_policy.py': '35453cdc9b9259c45fd545c53f7fa6ad41e882d7c2803cd2fa789c2f56b173a4',
    'bin/clm_librarian_distill.py': '005e86dd844ef7b512bef426038b6cd3499c236296321e29d6494123c51a68f2',
    'bin/clm_folder_watcher.py': '5ce0fe524d175c3202a19b529bb7671035c163f9ded951911905766780c98a98',
    'bin/clm_lib/input_pipeline.py': 'd2da61664ea120de2b4303f1eca0a62fce6c9dafad5f303ab56bf1378d8c75c4',
}
import os
base = 'D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ'
for f in files:
    p = os.path.join(base, f).replace('/', '\\')
    try:
        data = open(p, 'rb').read().replace(b'\r\n', b'\n').replace(b'\r', b'\n')
        sha = hashlib.sha256(data).hexdigest()
        match = 'MATCH' if sha == expected[f] else 'MISMATCH'
        print('%s: %s' % (f.split('/')[-1], match))
        if match == 'MISMATCH':
            print('  got: %s' % sha)
            print('  exp: %s' % expected[f])
    except Exception as e:
        print('%s: ERROR %s' % (f, e))

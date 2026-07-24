import sys  
sys.path.insert(0, '.')  
import clm_librarian_api as api  
from clm_librarian_adjudication import adjudicate  
  
machine = { 
    'cluster_id': 'c', 'raw_ids': [1], 'distilled_point_ids': [10], 
    'rag_chunk_ids': [20], 'vector_chunk_ids': [], 
    'coverage': {}, 'warnings': [], 'objects': {}, 
    'candidate_only': True, 'apply_status': 'candidate_only', 'read_only': True, 
} 
  
llm = { 
    'cluster_id': 'c', 'candidate_only': True, 
    'apply_status': 'candidate_only', 'findings': [], 
} 
  
r1 = adjudicate(machine, llm) 
r2 = api.handle_librarian_adjudication({'machine_report': machine, 'local_llm_final': llm}) 
  
with open('COMC1_DEBUG7.txt','w') as f: 
    f.write('direct: ' + str(hex(id(r1))) + ' keys: ' + str(sorted(r1.keys())) + '\n') 
    f.write('has raw_vs_local_llm_gaps: ' + str('raw_vs_local_llm_gaps' in r1) + '\n') 
    f.write('has raw_vs_Qwen3_gaps: ' + str('raw_vs_Qwen3_gaps' in r1) + '\n') 
    f.write('---\n') 
    f.write('api: ' + str(hex(id(r2))) + ' keys: ' + str(sorted(r2.keys())) + '\n') 
    f.write('has raw_vs_local_llm_gaps: ' + str('raw_vs_local_llm_gaps' in r2) + '\n') 
    f.write('has raw_vs_Qwen3_gaps: ' + str('raw_vs_Qwen3_gaps' in r2) + '\n')
